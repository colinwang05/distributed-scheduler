#include "ds/worker.h"

#include <algorithm>
#include <stdexcept>

#include <grpcpp/grpcpp.h>

#include "ds/convert.h"
#include "ds/jobs.h"
#include "ds/rpc.h"
#include "ds/scheduler_core.h"

namespace ds {

class Worker::Service final : public v1::Worker::Service {
 public:
  explicit Service(Worker& owner) : owner_(owner) {}

  grpc::Status AssignJob(grpc::ServerContext*, const v1::AssignJobRequest* request,
                         v1::AssignJobResponse* response) override {
    const auto spec = from_proto(request->spec());
    if (!spec) {
      response->set_accepted(false);  // the scheduler requeues it
      return grpc::Status::OK;
    }
    response->set_accepted(owner_.start_job(request->job_id(), request->attempt_id(), *spec));
    return grpc::Status::OK;
  }

 private:
  Worker& owner_;
};

Worker::Worker(WorkerConfig config)
    : config_(std::move(config)),
      scheduler_(v1::Scheduler::NewStub(grpc::CreateChannel(
          config_.scheduler_address, grpc::InsecureChannelCredentials()))),
      pool_(config_.capacity.cpu_cores),
      service_(std::make_unique<Service>(*this)) {}

Worker::~Worker() { stop(); }

int Worker::start() {
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort(config_.listen_address, grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(service_.get());
  server_ = builder.BuildAndStart();
  if (!server_ || port == 0) {
    throw std::runtime_error("worker could not listen on " + config_.listen_address);
  }
  advertise_address_ = config_.advertise_host + ":" + std::to_string(port);
  heartbeat_thread_ = std::thread([this] { heartbeat_loop(); });
  report_thread_ = std::thread([this] { report_loop(); });
  timer_thread_ = std::thread([this] { timer_loop(); });
  return port;
}

void Worker::wait() {
  if (server_) server_->Wait();
}

void Worker::stop() {
  {
    std::lock_guard lock(mutex_);
    if (stopped_) return;
    stopped_ = true;
    for (auto& [attempt, job] : running_) job->cancel(CancelReason::kStopping);
  }
  cv_.notify_all();
  if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
  if (report_thread_.joinable()) report_thread_.join();
  if (timer_thread_.joinable()) timer_thread_.join();
  if (server_) server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(1));
  pool_.shutdown();  // waits for the cancelled chunks to return
}

// --- Running jobs ----------------------------------------------------------

bool Worker::RunningJob::cancel(CancelReason why) {
  CancelReason expected = CancelReason::kNone;
  if (!reason.compare_exchange_strong(expected, why)) return false;
  cancelled = true;  // after reason, so anyone who sees the flag sees why
  return true;
}

void Worker::RunningJob::fail(const std::string& message) {
  {
    std::lock_guard lock(error_mutex);
    if (error.empty()) error = message.empty() ? "job failed" : message;
  }
  cancel(CancelReason::kFailed);
}

bool Worker::start_job(JobId job, AttemptId attempt, const JobSpec& spec) {
  auto running = std::make_shared<RunningJob>();
  running->job = job;
  running->attempt = attempt;
  if (spec.time_limit > Duration::zero()) {
    running->deadline = std::chrono::steady_clock::now() + spec.time_limit;
  }
  {
    std::lock_guard lock(mutex_);
    if (stopped_) return false;
    // A repeated AssignJob for an attempt we already run: accept, don't rerun.
    if (!running_.emplace(attempt, running).second) return true;
    reports_.push_back({job, attempt, false, false, ""});
  }
  cv_.notify_all();  // the reporter, and the timer if there is a deadline

  std::shared_ptr<JobRun> run;
  try {
    run = std::make_shared<JobRun>(config_.make_job ? config_.make_job(spec) : make_job(spec));
  } catch (const std::exception& e) {
    running->fail(e.what());
  } catch (...) {
    running->fail("could not create the job");
  }
  if (!run) {
    finish_job(*running, nullptr);
    return true;
  }

  const std::size_t cores = std::max<std::size_t>(1, spec.resources.cpu_cores);
  try {
    run_chunks(
        pool_, run->chunks, cores,
        [running, run](std::size_t i) {
          if (running->cancelled) return;  // skip what is left once cancelled
          try {
            run->chunk(i, running->cancelled);
          } catch (const std::exception& e) {
            running->fail(e.what());
          } catch (...) {
            running->fail("unknown exception");
          }
        },
        // Runs on a pool thread: only hand the report off, never wait here.
        [this, running, run] { finish_job(*running, run.get()); });
  } catch (const std::runtime_error&) {
    // The pool is shutting down because the worker is stopping.
    std::lock_guard lock(mutex_);
    running_.erase(attempt);
  }
  return true;
}

void Worker::finish_job(RunningJob& job, JobRun* run) {
  std::optional<Report> report;
  switch (job.reason.load()) {
    case CancelReason::kNone:
      try {
        report = Report{job.job, job.attempt, true, true, run->result()};
      } catch (const std::exception& e) {
        report = Report{job.job, job.attempt, true, false, e.what()};
      } catch (...) {
        report = Report{job.job, job.attempt, true, false, "could not build the result"};
      }
      break;
    case CancelReason::kFailed: {
      std::lock_guard lock(job.error_mutex);
      report = Report{job.job, job.attempt, true, false, job.error};
      break;
    }
    case CancelReason::kTimeLimit:
      report = Report{job.job, job.attempt, true, false, kTimeLimitError};
      break;
    case CancelReason::kRefused:
    case CancelReason::kLostContact:
    case CancelReason::kStopping:
      break;  // the scheduler has already given up on this attempt
  }

  {
    std::lock_guard lock(mutex_);
    running_.erase(job.attempt);
    if (report) reports_.push_back(std::move(*report));
  }
  cv_.notify_all();
}

void Worker::cancel(AttemptId attempt, CancelReason why) {
  std::lock_guard lock(mutex_);
  const auto it = running_.find(attempt);
  if (it != running_.end()) it->second->cancel(why);
}

std::size_t Worker::cancel_all(CancelReason why) {
  std::lock_guard lock(mutex_);
  std::size_t cancelled = 0;
  for (auto& [attempt, job] : running_) {
    if (job->cancel(why)) ++cancelled;
  }
  return cancelled;
}

std::size_t Worker::running_jobs() const {
  std::lock_guard lock(mutex_);
  return running_.size();
}

void Worker::timer_loop() {
  std::unique_lock lock(mutex_);
  while (!stopped_) {
    const auto now = std::chrono::steady_clock::now();
    std::optional<std::chrono::steady_clock::time_point> next;
    for (auto& [attempt, job] : running_) {
      if (!job->deadline || job->cancelled) continue;
      if (*job->deadline <= now) {
        job->cancel(CancelReason::kTimeLimit);
        log("job " + std::to_string(job->job) + " passed its time limit; cancelled");
      } else if (!next || *job->deadline < *next) {
        next = job->deadline;
      }
    }
    // Woken early by stop() and by new jobs, which may have sooner deadlines.
    if (next) {
      cv_.wait_until(lock, *next);
    } else {
      cv_.wait(lock);
    }
  }
}

// --- Reporting -------------------------------------------------------------

void Worker::enqueue(Report report) {
  {
    std::lock_guard lock(mutex_);
    reports_.push_back(std::move(report));
  }
  cv_.notify_all();  // all: the heartbeat thread waits on the same variable
}

void Worker::report_loop() {
  std::unique_lock lock(mutex_);
  for (;;) {
    cv_.wait(lock, [this] { return stopped_ || !reports_.empty(); });
    if (stopped_) return;

    const Report report = reports_.front();  // FIFO keeps running before completion
    lock.unlock();
    const bool answered = send(report);
    lock.lock();

    if (answered) {
      reports_.pop_front();
    } else {
      cv_.wait_for(lock, config_.report_retry_delay, [this] { return stopped_; });
    }
  }
}

bool Worker::send(const Report& report) {
  grpc::ClientContext context;
  set_timeout(context, config_.rpc_timeout);
  const std::string name = "job " + std::to_string(report.job) + " attempt " +
                           std::to_string(report.attempt);

  if (!report.completion) {
    v1::ReportRunningRequest request;
    request.set_job_id(report.job);
    request.set_attempt_id(report.attempt);
    v1::ReportRunningResponse response;
    if (!scheduler_->ReportRunning(&context, request, &response).ok()) return false;
    if (!response.accepted()) {
      // Another attempt replaced this one, or the job is over. Stop working on it.
      log(name + " is no longer valid; cancelled");
      cancel(report.attempt, CancelReason::kRefused);
    }
    return true;
  }

  v1::ReportCompletionRequest request;
  request.set_job_id(report.job);
  request.set_attempt_id(report.attempt);
  request.set_success(report.success);
  request.set_result(report.result);
  v1::ReportCompletionResponse response;
  if (!scheduler_->ReportCompletion(&context, request, &response).ok()) return false;

  const auto result = from_proto(response.status());
  if (result == CompletionResult::kStale || result == CompletionResult::kUnknownJob) {
    log("result for " + name + " was discarded");
  }
  return true;  // every answer is final
}

// --- Registration and heartbeats -------------------------------------------

bool Worker::register_once() {
  v1::RegisterWorkerRequest request;
  request.set_worker_id(config_.id);
  request.set_address(advertise_address_);
  request.mutable_capacity()->set_cpu_cores(config_.capacity.cpu_cores);
  request.mutable_capacity()->set_memory_mb(config_.capacity.memory_mb);
  v1::RegisterWorkerResponse response;
  grpc::ClientContext context;
  set_timeout(context, config_.rpc_timeout);
  const grpc::Status status = scheduler_->RegisterWorker(&context, request, &response);
  if (!status.ok()) {
    log("could not register: " + status.error_message());
  }
  return status.ok();
}

void Worker::heartbeat_loop() {
  auto last_contact = std::chrono::steady_clock::now();
  for (;;) {
    if (!registered_) {
      if (register_once()) {
        registered_ = true;
        last_contact = std::chrono::steady_clock::now();
        log("registered as " + advertise_address_);
      }
    } else {
      v1::HeartbeatRequest request;
      request.set_worker_id(config_.id);
      v1::HeartbeatResponse response;
      grpc::ClientContext context;
      set_timeout(context, config_.rpc_timeout);
      if (scheduler_->Heartbeat(&context, request, &response).ok()) {
        last_contact = std::chrono::steady_clock::now();
        if (!response.known()) {
          // The scheduler restarted or declared us dead, so it has already
          // given our jobs up. Stop them, then join again at once.
          const std::size_t n = cancel_all(CancelReason::kLostContact);
          log("scheduler forgot us; cancelled " + std::to_string(n) +
              " jobs and registering again");
          registered_ = false;
          continue;
        }
      }
    }

    // Unreachable for too long: the scheduler is about to hand our jobs to
    // other workers, so stop spending cores on them.
    if (std::chrono::steady_clock::now() - last_contact >= config_.contact_timeout) {
      if (const std::size_t n = cancel_all(CancelReason::kLostContact)) {
        log("no contact with the scheduler; cancelled " + std::to_string(n) + " jobs");
      }
    }

    std::unique_lock lock(mutex_);
    if (cv_.wait_for(lock, config_.heartbeat_interval, [this] { return stopped_; })) return;
  }
}

void Worker::log(const std::string& message) const {
  log_line("[worker " + config_.id + "] " + message);
}

}  // namespace ds
