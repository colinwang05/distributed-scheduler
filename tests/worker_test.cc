// A real Worker against a fake scheduler, so each failure the worker must
// handle can be caused on purpose. Timings are real: tests wait for
// conditions with a timeout and never assert how long something took.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "ds/rpc.h"
#include "ds/scheduler_core.h"
#include "ds/worker.h"
#include "scheduler.grpc.pb.h"
#include "test_util.h"

namespace ds {
namespace {

using namespace std::chrono_literals;

bool wait_until(const std::function<bool()>& done, std::chrono::seconds timeout = 10s) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (done()) return true;
    std::this_thread::sleep_for(5ms);
  }
  return done();
}

struct Completion {
  JobId job = 0;
  AttemptId attempt = 0;
  bool success = false;
  std::string result;
};

// Answers like a scheduler, but its answers are set by the test.
class FakeScheduler final : public v1::Scheduler::Service {
 public:
  std::atomic<bool> refuse_running{false};
  std::atomic<bool> known{true};        // what Heartbeat answers
  std::atomic<bool> unreachable{false}; // Heartbeat and Register fail
  std::atomic<int> registrations{0};

  grpc::Status RegisterWorker(grpc::ServerContext*, const v1::RegisterWorkerRequest*,
                              v1::RegisterWorkerResponse*) override {
    if (unreachable) return {grpc::StatusCode::UNAVAILABLE, "down"};
    ++registrations;
    return grpc::Status::OK;
  }

  grpc::Status Heartbeat(grpc::ServerContext*, const v1::HeartbeatRequest*,
                         v1::HeartbeatResponse* response) override {
    if (unreachable) return {grpc::StatusCode::UNAVAILABLE, "down"};
    response->set_known(known);
    return grpc::Status::OK;
  }

  grpc::Status ReportRunning(grpc::ServerContext*, const v1::ReportRunningRequest*,
                             v1::ReportRunningResponse* response) override {
    response->set_accepted(!refuse_running);
    return grpc::Status::OK;
  }

  grpc::Status ReportCompletion(grpc::ServerContext*, const v1::ReportCompletionRequest* request,
                                v1::ReportCompletionResponse* response) override {
    {
      std::lock_guard lock(mutex_);
      completions_.push_back({request->job_id(), request->attempt_id(), request->success(),
                              request->result()});
    }
    response->set_status(v1::COMPLETION_STATUS_ACCEPTED);
    return grpc::Status::OK;
  }

  std::vector<Completion> completions() {
    std::lock_guard lock(mutex_);
    return completions_;
  }

 private:
  std::mutex mutex_;
  std::vector<Completion> completions_;
};

// A job whose chunks run until cancelled. Counts how many chunks started.
struct BlockingJob {
  std::shared_ptr<std::atomic<int>> started = std::make_shared<std::atomic<int>>(0);

  JobRun operator()(const JobSpec& spec) const {
    JobRun run;
    run.chunks = spec.resources.cpu_cores;
    run.chunk = [started = started](std::size_t, const std::atomic<bool>& cancelled) {
      ++*started;
      while (!cancelled) std::this_thread::sleep_for(1ms);
    };
    run.result = [] { return "never"; };
    return run;
  }
};

class WorkerTest : public ::testing::Test {
 protected:
  void SetUp() override { logging_enabled() = false; }

  void TearDown() override {
    if (worker_) worker_->stop();
    if (server_) server_->Shutdown();
  }

  // Starts the fake scheduler and a worker with 2 cores that builds jobs with
  // make_job, and waits until the worker has registered.
  void start(std::function<JobRun(const JobSpec&)> make_job,
             Duration contact_timeout = Duration(4000)) {
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&scheduler_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(port, 0);

    WorkerConfig config;
    config.id = "w";
    config.capacity = {2, 1000};
    config.scheduler_address = "127.0.0.1:" + std::to_string(port);
    config.listen_address = "127.0.0.1:0";
    config.heartbeat_interval = 20ms;
    config.rpc_timeout = 500ms;
    config.report_retry_delay = 10ms;
    config.contact_timeout = contact_timeout;
    config.make_job = std::move(make_job);
    worker_ = std::make_unique<Worker>(config);
    const int worker_port = worker_->start();
    worker_stub_ = v1::Worker::NewStub(grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(worker_port), grpc::InsecureChannelCredentials()));
    ASSERT_TRUE(wait_until([&] { return worker_->registered(); }));
  }

  // Sends AssignJob as the scheduler would. Returns whether it was accepted.
  bool assign(JobId job, AttemptId attempt, std::uint32_t cores = 2,
              Duration time_limit = Duration(0)) {
    v1::AssignJobRequest request;
    request.set_job_id(job);
    request.set_attempt_id(attempt);
    request.mutable_spec()->set_type(v1::JOB_TYPE_SLEEP);
    request.mutable_spec()->mutable_resources()->set_cpu_cores(cores);
    request.mutable_spec()->mutable_resources()->set_memory_mb(10);
    request.mutable_spec()->set_time_limit_ms(static_cast<std::uint64_t>(time_limit.count()));
    v1::AssignJobResponse response;
    grpc::ClientContext context;
    set_timeout(context, Duration(2000));
    EXPECT_TRUE(worker_stub_->AssignJob(&context, request, &response).ok());
    return response.accepted();
  }

  Completion wait_for_completion() {
    EXPECT_TRUE(wait_until([&] { return !scheduler_.completions().empty(); }));
    const auto all = scheduler_.completions();
    return all.empty() ? Completion{} : all.front();
  }

  FakeScheduler scheduler_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<Worker> worker_;
  std::unique_ptr<v1::Worker::Stub> worker_stub_;
};

TEST_F(WorkerTest, FinishedJobReportsSuccess) {
  start([](const JobSpec&) {
    JobRun run;
    run.chunks = 4;
    run.chunk = [](std::size_t, const std::atomic<bool>&) {};
    run.result = [] { return "ok"; };
    return run;
  });
  ASSERT_TRUE(assign(1, 10));
  const Completion c = wait_for_completion();
  EXPECT_EQ(c.attempt, 10u);
  EXPECT_TRUE(c.success);
  EXPECT_EQ(c.result, "ok");
  EXPECT_TRUE(wait_until([&] { return worker_->running_jobs() == 0; }));
}

TEST_F(WorkerTest, ThrowingChunkReportsFailure) {
  auto ran = std::make_shared<std::atomic<int>>(0);
  start([ran](const JobSpec&) {
    JobRun run;
    run.chunks = 100;
    // Chunk 0 throws; every other chunk runs until cancelled. So the job
    // only ends if the throw cancels it.
    run.chunk = [ran](std::size_t i, const std::atomic<bool>& cancelled) {
      ++*ran;
      if (i == 0) throw std::runtime_error("boom");
      while (!cancelled) std::this_thread::sleep_for(1ms);
    };
    run.result = [] { return "should not be called"; };
    return run;
  });
  ASSERT_TRUE(assign(1, 10));
  const Completion c = wait_for_completion();
  EXPECT_FALSE(c.success);
  EXPECT_EQ(c.result, "boom");
  EXPECT_TRUE(wait_until([&] { return worker_->running_jobs() == 0; }));
  // Chunks after the failure are skipped. With 2 cores, at most chunk 0 and
  // one other chunk started, whichever thread got there first.
  EXPECT_LE(ran->load(), 2);
}

TEST_F(WorkerTest, ThrowingResultReportsFailure) {
  start([](const JobSpec&) {
    JobRun run;
    run.chunks = 1;
    run.chunk = [](std::size_t, const std::atomic<bool>&) {};
    run.result = []() -> std::string { throw std::runtime_error("bad result"); };
    return run;
  });
  ASSERT_TRUE(assign(1, 10));
  const Completion c = wait_for_completion();
  EXPECT_FALSE(c.success);
  EXPECT_EQ(c.result, "bad result");
}

TEST_F(WorkerTest, JobThatCannotBeCreatedReportsFailure) {
  start([](const JobSpec&) -> JobRun { throw std::invalid_argument("bad params"); });
  ASSERT_TRUE(assign(1, 10));
  const Completion c = wait_for_completion();
  EXPECT_FALSE(c.success);
  EXPECT_EQ(c.result, "bad params");
  EXPECT_EQ(worker_->running_jobs(), 0u);
}

TEST_F(WorkerTest, RefusedReportRunningCancelsTheJob) {
  BlockingJob job;
  start(job);
  scheduler_.refuse_running = true;
  ASSERT_TRUE(assign(1, 10));
  EXPECT_TRUE(wait_until([&] { return worker_->running_jobs() == 0; }));
  EXPECT_TRUE(scheduler_.completions().empty());  // nothing to report
}

TEST_F(WorkerTest, TimeLimitCancelsAndReportsFailure) {
  BlockingJob job;
  start(job);
  ASSERT_TRUE(assign(1, 10, 2, Duration(50)));
  const Completion c = wait_for_completion();
  EXPECT_FALSE(c.success);
  EXPECT_EQ(c.result, kTimeLimitError);
  EXPECT_TRUE(wait_until([&] { return worker_->running_jobs() == 0; }));
}

TEST_F(WorkerTest, ForgottenWorkerCancelsJobsAndRegistersAgain) {
  BlockingJob job;
  start(job);
  ASSERT_TRUE(assign(1, 10));
  ASSERT_TRUE(wait_until([&] { return *job.started == 2; }));

  const int before = scheduler_.registrations;
  scheduler_.known = false;
  EXPECT_TRUE(wait_until([&] { return worker_->running_jobs() == 0; }));
  scheduler_.known = true;
  EXPECT_TRUE(wait_until([&] { return scheduler_.registrations > before; }));
  EXPECT_TRUE(scheduler_.completions().empty());
}

TEST_F(WorkerTest, UnreachableSchedulerCancelsJobs) {
  BlockingJob job;
  start(job, Duration(200));
  ASSERT_TRUE(assign(1, 10));
  ASSERT_TRUE(wait_until([&] { return *job.started == 2; }));

  scheduler_.unreachable = true;
  EXPECT_TRUE(wait_until([&] { return worker_->running_jobs() == 0; }));
}

TEST_F(WorkerTest, JobsKeepRunningWhileHeartbeatsSucceed) {
  BlockingJob job;
  start(job, Duration(200));
  ASSERT_TRUE(assign(1, 10));
  ASSERT_TRUE(wait_until([&] { return *job.started == 2; }));
  // Several contact timeouts pass with heartbeats succeeding.
  std::this_thread::sleep_for(600ms);
  EXPECT_EQ(worker_->running_jobs(), 1u);
}

TEST_F(WorkerTest, RepeatedAssignmentRunsOnce) {
  BlockingJob job;
  start(job);
  ASSERT_TRUE(assign(1, 10, 1));
  ASSERT_TRUE(assign(1, 10, 1));
  ASSERT_TRUE(wait_until([&] { return *job.started >= 1; }));
  EXPECT_EQ(worker_->running_jobs(), 1u);
}

TEST_F(WorkerTest, StopCancelsRunningJobs) {
  BlockingJob job;
  start(job);
  ASSERT_TRUE(assign(1, 10));
  ASSERT_TRUE(wait_until([&] { return *job.started == 2; }));
  worker_->stop();  // would hang forever if the chunks were not cancelled
  EXPECT_EQ(worker_->running_jobs(), 0u);
}

TEST_F(WorkerTest, StoppedWorkerRefusesAssignments) {
  BlockingJob job;
  start(job);
  // Stop only the job side: AssignJob must be refused, not silently dropped.
  worker_->stop();
  v1::AssignJobRequest request;
  request.set_job_id(1);
  request.set_attempt_id(10);
  v1::AssignJobResponse response;
  grpc::ClientContext context;
  set_timeout(context, Duration(500));
  const grpc::Status status = worker_stub_->AssignJob(&context, request, &response);
  EXPECT_FALSE(status.ok() && response.accepted());
}

}  // namespace
}  // namespace ds
