// A real scheduler and workers talking gRPC over localhost, all in this process.
// Timings are real, so tests wait for conditions with a generous timeout and
// never assert how long something took.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

#include "ds/client.h"
#include "ds/jobs.h"
#include "ds/rpc.h"
#include "ds/scheduler_core.h"
#include "ds/scheduler_server.h"
#include "ds/worker.h"
#include "test_util.h"

namespace ds {
namespace {

using namespace std::chrono_literals;

bool wait_until(const std::function<bool()>& done, std::chrono::seconds timeout = 15s) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (done()) return true;
    std::this_thread::sleep_for(10ms);
  }
  return done();
}

bool is_final(JobState s) { return s == JobState::kSucceeded || s == JobState::kFailed; }

class Cluster : public ::testing::Test {
 protected:
  void SetUp() override {
    logging_enabled() = false;
    SchedulerServerConfig config;
    config.listen_address = "127.0.0.1:0";
    config.core.lease_duration = 500ms;
    config.loop_interval = 10ms;
    config.rpc_timeout = scheduler_rpc_timeout_;
    scheduler_ = std::make_unique<SchedulerServer>(config);
    address_ = "127.0.0.1:" + std::to_string(scheduler_->start());
    client_ = std::make_unique<SchedulerClient>(address_);
  }

  void TearDown() override {
    for (auto& w : workers_) w->stop();
    scheduler_->stop();
  }

  Worker& add_worker(const std::string& id, std::uint32_t cores = 4,
                     std::function<JobRun(const JobSpec&)> make_job = nullptr) {
    WorkerConfig config;
    config.id = id;
    config.capacity = {cores, 8000};
    config.scheduler_address = address_;
    config.listen_address = "127.0.0.1:0";
    config.heartbeat_interval = 50ms;
    config.rpc_timeout = 500ms;
    config.report_retry_delay = 20ms;
    config.make_job = std::move(make_job);
    workers_.push_back(std::make_unique<Worker>(config));
    Worker& worker = *workers_.back();
    worker.start();
    EXPECT_TRUE(wait_until([&] { return worker.registered(); }));
    return worker;
  }

  JobId submit(JobType type, const std::string& params, std::uint32_t cores = 1,
               std::uint32_t retries = 0) {
    JobSpec spec = test::job(cores, 100, 0, retries);
    spec.type = type;
    spec.params = params;
    const SubmitResult result = client_->submit(spec);
    EXPECT_TRUE(result.accepted) << result.error;
    return result.job_id;
  }

  JobStatus wait_for(JobId id, const std::function<bool(const JobStatus&)>& done) {
    std::optional<JobStatus> last;
    EXPECT_TRUE(wait_until([&] {
      last = client_->status(id);
      return last && done(*last);
    })) << "job " << id << " stuck in " << (last ? static_cast<int>(last->state) : -1);
    return last.value_or(JobStatus{});
  }

  JobStatus wait_until_final(JobId id) {
    return wait_for(id, [](const JobStatus& s) { return is_final(s.state); });
  }

  Duration scheduler_rpc_timeout_ = 500ms;  // for AssignJob; set before SetUp
  std::unique_ptr<SchedulerServer> scheduler_;
  std::string address_;
  std::unique_ptr<SchedulerClient> client_;
  std::vector<std::unique_ptr<Worker>> workers_;
};

TEST_F(Cluster, OneJobRunsToCompletion) {
  add_worker("a");
  const JobId id = submit(JobType::kSleep, "20", 2);
  const JobStatus s = wait_until_final(id);
  EXPECT_EQ(s.state, JobState::kSucceeded);
  EXPECT_EQ(s.result, "slept 20ms");
  EXPECT_EQ(s.worker, "a");
}

TEST_F(Cluster, ManyJobsAllFinishAndFreeTheirResources) {
  add_worker("a");
  add_worker("b");
  std::vector<JobId> ids;
  for (int i = 0; i < 40; ++i) ids.push_back(submit(JobType::kSleep, "5", 1 + i % 2));

  std::set<WorkerId> used;
  for (JobId id : ids) {
    const JobStatus s = wait_until_final(id);
    EXPECT_EQ(s.state, JobState::kSucceeded) << "job " << id;
    if (s.worker) used.insert(*s.worker);
  }
  EXPECT_EQ(used, (std::set<WorkerId>{"a", "b"}));
  for (const auto& w : scheduler_->core().workers()) EXPECT_EQ(w.free, w.total) << w.id;
}

TEST_F(Cluster, OversizedJobIsRejected) {
  add_worker("a", 4);
  JobSpec spec = test::job(8);
  spec.params = "1";
  const SubmitResult result = client_->submit(spec);
  EXPECT_FALSE(result.accepted);
  EXPECT_FALSE(result.error.empty());
}

TEST_F(Cluster, FailingJobIsRetriedThenFails) {
  add_worker("a");
  const JobId id = submit(JobType::kMatrixMultiply, "", 1, /*retries=*/1);
  const JobStatus s = wait_until_final(id);
  EXPECT_EQ(s.state, JobState::kFailed);
  EXPECT_EQ(s.retries_used, 1u);
  EXPECT_NE(s.result.find("missing param 'n'"), std::string::npos) << s.result;
}

// The result of running a job in this process, to compare with the cluster's.
std::string run_locally(JobType type, const std::string& params) {
  JobSpec spec = test::job(1);
  spec.type = type;
  spec.params = params;
  const JobRun run = make_job(spec);
  const std::atomic<bool> cancelled{false};
  for (std::size_t i = 0; i < run.chunks; ++i) run.chunk(i, cancelled);
  return run.result();
}

TEST_F(Cluster, MatrixMultiplyRunsOnSeveralCores) {
  add_worker("a");
  const JobStatus s = wait_until_final(submit(JobType::kMatrixMultiply, "n=64,seed=7", 4));
  EXPECT_EQ(s.state, JobState::kSucceeded) << s.result;
  EXPECT_EQ(s.result, run_locally(JobType::kMatrixMultiply, "n=64,seed=7"));
}

TEST_F(Cluster, SortRunsOnSeveralCores) {
  add_worker("a");
  const JobStatus s = wait_until_final(submit(JobType::kSort, "n=100000,seed=7", 4));
  EXPECT_EQ(s.state, JobState::kSucceeded) << s.result;
  EXPECT_EQ(s.result, run_locally(JobType::kSort, "n=100000,seed=7"));
}

TEST_F(Cluster, MonteCarloRunsOnSeveralCores) {
  add_worker("a");
  const JobStatus s = wait_until_final(submit(JobType::kMonteCarlo, "samples=500000,seed=7", 4));
  EXPECT_EQ(s.state, JobState::kSucceeded) << s.result;
  EXPECT_EQ(s.result, run_locally(JobType::kMonteCarlo, "samples=500000,seed=7"));
}

TEST_F(Cluster, JobMovesWhenItsWorkerDies) {
  Worker& a = add_worker("a", 2);
  const JobId id = submit(JobType::kSleep, "1000", 2);
  wait_for(id, [](const JobStatus& s) { return s.state == JobState::kRunning; });

  add_worker("b", 2);
  a.stop();  // heartbeats stop at once; returns after a's chunks finish

  const JobStatus s = wait_until_final(id);
  EXPECT_EQ(s.state, JobState::kSucceeded);
  EXPECT_EQ(s.worker, "b");
  EXPECT_EQ(s.worker_losses, 1u);
  EXPECT_EQ(s.retries_used, 0u);
}

TEST_F(Cluster, TimeLimitFailsTheJobAndFreesTheWorker) {
  add_worker("a", 2);
  JobSpec spec = test::job(2);
  spec.params = "600000";  // ten minutes, far longer than the test's timeouts
  spec.time_limit = 100ms;
  const SubmitResult submitted = client_->submit(spec);
  ASSERT_TRUE(submitted.accepted) << submitted.error;

  const JobStatus s = wait_until_final(submitted.job_id);
  EXPECT_EQ(s.state, JobState::kFailed);
  EXPECT_EQ(s.result, kTimeLimitError);
  // The worker cancelled the sleep, so its cores can run the next job.
  EXPECT_TRUE(wait_until([&] { return workers_[0]->running_jobs() == 0; }));
  EXPECT_EQ(wait_until_final(submit(JobType::kSleep, "1", 2)).state, JobState::kSucceeded);
}

TEST_F(Cluster, JobsWaitForAWorkerToJoin) {
  const JobId id = submit(JobType::kSleep, "1");
  EXPECT_EQ(client_->status(id)->state, JobState::kPending);
  add_worker("late");
  EXPECT_EQ(wait_until_final(id).state, JobState::kSucceeded);
}

TEST_F(Cluster, UnknownJobHasNoStatus) {
  EXPECT_FALSE(client_->status(123456).has_value());
}

TEST(Client, ThrowsWhenSchedulerIsUnreachable) {
  SchedulerClient client("127.0.0.1:1", 200ms);
  EXPECT_THROW(client.status(1), std::runtime_error);
}

// AssignJob may take far longer than usual, so a send that blocked the loop
// would block it for the whole test.
class PatientCluster : public Cluster {
 protected:
  PatientCluster() { scheduler_rpc_timeout_ = 60s; }
};

TEST_F(PatientCluster, SlowWorkerDoesNotDelayAssignmentsToOthers) {
  // Worker a takes a job, then hangs inside AssignJob until released. Shared,
  // so a handler still hanging after a failed assertion has them to use.
  auto release = std::make_shared<test::Event>();
  auto a_hanging = std::make_shared<std::atomic<bool>>(false);
  struct ReleaseOnExit {
    std::shared_ptr<test::Event> event;
    ~ReleaseOnExit() { event->set(); }
  } release_on_exit{release};
  add_worker("a", 1, [release, a_hanging](const JobSpec& spec) {
    *a_hanging = true;
    release->wait(std::chrono::seconds(30));
    return make_job(spec);
  });
  add_worker("b", 1);

  // Ties go to the smallest id, so the first job goes to a.
  const JobId first = submit(JobType::kSleep, "0");
  ASSERT_TRUE(wait_until([&] { return a_hanging->load(); }));

  // a's only core is reserved, so this one goes to b, and must get there
  // while a's AssignJob is still unanswered.
  const JobStatus second = wait_until_final(submit(JobType::kSleep, "0"));
  EXPECT_EQ(second.state, JobState::kSucceeded);
  EXPECT_EQ(second.worker, "b");

  release->set();
  EXPECT_EQ(wait_until_final(first).state, JobState::kSucceeded);
}

}  // namespace
}  // namespace ds
