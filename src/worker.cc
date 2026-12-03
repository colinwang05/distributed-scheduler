#include "ds/worker.h"

#include <algorithm>
#include <stdexcept>

#include <grpcpp/grpcpp.h>

#include "ds/convert.h"
#include "ds/jobs.h"
#include "ds/rpc.h"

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
    owner_.start_job(request->job_id(), request->attempt_id(), *spec);
    response->set_accepted(true);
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
  }
  cv_.notify_all();
  if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
  if (report_thread_.joinable()) report_thread_.join();
  if (server_) server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(1));
  pool_.shutdown();  // waits for running chunks; their reports are never sent
}

// --- Running jobs ----------------------------------------------------------

void Worker::start_job(JobId job, AttemptId attempt, const JobSpec& spec) {
  enqueue({job, attempt, false, false, ""});

  std::shared_ptr<JobRun> run;
  try {
    run = std::make_shared<JobRun>(make_job(spec));
  } catch (const std::exception& e) {
    enqueue({job, attempt, true, false, e.what()});
    return;
  }

  const std::size_t cores = std::max<std::size_t>(1, spec.resources.cpu_cores);
  try {
    run_chunks(
        pool_, run->chunks, cores, [run](std::size_t i) { run->chunk(i); },
        // Runs on a pool thread: only hand the report off, never wait here.
        [this, run, job, attempt] { enqueue({job, attempt, true, true, run->result()}); });
  } catch (const std::runtime_error&) {
    // The pool is shutting down because the worker is stopping.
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
      log_line("[worker " + config_.id + "] " + name + " is no longer valid");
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
    log_line("[worker " + config_.id + "] result for " + name + " was discarded");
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
    log_line("[worker " + config_.id + "] could not register: " + status.error_message());
  }
  return status.ok();
}

void Worker::heartbeat_loop() {
  for (;;) {
    if (!registered_) {
      if (register_once()) {
        registered_ = true;
        log_line("[worker " + config_.id + "] registered as " + advertise_address_);
      }
    } else {
      v1::HeartbeatRequest request;
      request.set_worker_id(config_.id);
      v1::HeartbeatResponse response;
      grpc::ClientContext context;
      set_timeout(context, config_.rpc_timeout);
      if (scheduler_->Heartbeat(&context, request, &response).ok() && !response.known()) {
        log_line("[worker " + config_.id + "] scheduler forgot us; registering again");
        registered_ = false;
        continue;  // re-register now, not after another interval
      }
    }

    std::unique_lock lock(mutex_);
    if (cv_.wait_for(lock, config_.heartbeat_interval, [this] { return stopped_; })) return;
  }
}

}  // namespace ds
