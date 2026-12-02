#include <gtest/gtest.h>

#include "ds/scheduler_core.h"
#include "test_util.h"

namespace ds {
namespace {

using test::job;
using namespace std::chrono_literals;

class SchedulerCoreTest : public ::testing::Test {
 protected:
  ManualClock clock;
  SchedulerConfig config{QueueOrder::kFifo, PlacementPolicy::kLeastLoaded, 5000ms, 30000ms};
  SchedulerCore core{config, clock};

  void add_worker(const char* id, std::uint32_t cores = 4) {
    core.register_worker(id, {cores, 8000});
  }
  JobId submit(const JobSpec& spec) {
    const auto r = core.submit(spec);
    EXPECT_TRUE(r.accepted) << r.error;
    return r.job_id;
  }
  Assignment schedule_one() {
    const auto a = core.schedule();
    EXPECT_EQ(a.size(), 1u);
    return a.empty() ? Assignment{} : a.front();
  }
  JobState state(JobId id) { return core.status(id).value().state; }
  std::uint32_t free_cores(std::size_t i = 0) { return core.workers().at(i).free.cpu_cores; }
};

// --- Submission ------------------------------------------------------------

TEST_F(SchedulerCoreTest, SubmittedJobStartsPending) {
  const auto id = submit(job(1));
  EXPECT_EQ(state(id), JobState::kPending);
  EXPECT_TRUE(core.schedule().empty()) << "no workers yet";
}

TEST_F(SchedulerCoreTest, RetriedSubmitDoesNotCreateASecondJob) {
  auto spec = job(1);
  spec.request_id = "abc";
  EXPECT_EQ(submit(spec), submit(spec));
}

TEST_F(SchedulerCoreTest, EmptyRequestIdIsNeverDeduplicated) {
  EXPECT_NE(submit(job(1)), submit(job(1)));
}

TEST_F(SchedulerCoreTest, RejectsZeroCores) {
  EXPECT_FALSE(core.submit(job(0)).accepted);
}

TEST_F(SchedulerCoreTest, RejectsJobTooBigForEveryWorker) {
  add_worker("a", 4);
  EXPECT_FALSE(core.submit(job(5)).accepted);
}

TEST_F(SchedulerCoreTest, UnknownJobHasNoStatus) {
  EXPECT_FALSE(core.status(42).has_value());
}

// --- Placement and reservation ---------------------------------------------

TEST_F(SchedulerCoreTest, SchedulingReservesResources) {
  add_worker("a");
  const auto id = submit(job(3));
  const auto a = schedule_one();
  EXPECT_EQ(a.job_id, id);
  EXPECT_EQ(a.worker_id, "a");
  EXPECT_NE(a.attempt_id, 0u);
  EXPECT_EQ(state(id), JobState::kAssigned);
  EXPECT_EQ(free_cores(), 1u);
}

TEST_F(SchedulerCoreTest, NeverOversubscribes) {
  add_worker("a", 4);
  for (int i = 0; i < 10; ++i) submit(job(1));
  EXPECT_EQ(core.schedule().size(), 4u);
  EXPECT_TRUE(core.schedule().empty());
  EXPECT_EQ(free_cores(), 0u);
}

TEST_F(SchedulerCoreTest, MemoryAloneCanBlockPlacement) {
  add_worker("a");
  submit(job(1, 6000));
  submit(job(1, 6000));
  EXPECT_EQ(core.schedule().size(), 1u);
}

TEST_F(SchedulerCoreTest, SmallerJobMayPassOneThatDoesNotFit) {
  add_worker("a", 4);
  submit(job(3));
  schedule_one();
  const auto big = submit(job(2));
  const auto small = submit(job(1));
  EXPECT_EQ(schedule_one().job_id, small);
  EXPECT_EQ(state(big), JobState::kPending);
}

TEST_F(SchedulerCoreTest, StarvedJobBlocksThoseBehindIt) {
  add_worker("a", 4);
  submit(job(3));
  const auto running = schedule_one();
  const auto big = submit(job(4));
  clock.advance(30000ms);
  core.heartbeat("a");
  submit(job(1));
  EXPECT_TRUE(core.schedule().empty()) << "the free core must be held for the big job";
  core.complete(running.job_id, running.attempt_id, true, "");
  EXPECT_EQ(schedule_one().job_id, big);
}

TEST_F(SchedulerCoreTest, ImpossibleStarvedJobDoesNotBlockTheQueue) {
  const auto huge = submit(job(64));  // accepted because no workers exist yet
  clock.advance(60000ms);
  add_worker("a", 4);
  const auto small = submit(job(1));
  EXPECT_EQ(schedule_one().job_id, small);
  EXPECT_EQ(state(huge), JobState::kPending);
}

// --- Completion ------------------------------------------------------------

TEST_F(SchedulerCoreTest, SuccessStoresResultAndFreesResources) {
  add_worker("a");
  const auto id = submit(job(2));
  const auto a = schedule_one();
  EXPECT_TRUE(core.mark_running(id, a.attempt_id));
  EXPECT_EQ(state(id), JobState::kRunning);
  EXPECT_EQ(core.complete(id, a.attempt_id, true, "42"), CompletionResult::kAccepted);
  EXPECT_EQ(state(id), JobState::kSucceeded);
  EXPECT_EQ(core.status(id)->result, "42");
  EXPECT_EQ(free_cores(), 4u);
}

TEST_F(SchedulerCoreTest, RepeatedCompletionIsIdempotent) {
  add_worker("a");
  const auto id = submit(job(2));
  const auto a = schedule_one();
  core.complete(id, a.attempt_id, true, "first");
  EXPECT_EQ(core.complete(id, a.attempt_id, true, "second"), CompletionResult::kDuplicate);
  EXPECT_EQ(core.status(id)->result, "first");
  EXPECT_EQ(free_cores(), 4u) << "resources must be released only once";
  EXPECT_FALSE(core.mark_running(id, a.attempt_id));
}

TEST_F(SchedulerCoreTest, CompletionForUnknownJob) {
  EXPECT_EQ(core.complete(42, 1, true, ""), CompletionResult::kUnknownJob);
}

TEST_F(SchedulerCoreTest, FailureRetriesThenGivesUp) {
  add_worker("a");
  const auto id = submit(job(1, 100, 0, /*max_retries=*/1));
  const auto first = schedule_one();
  EXPECT_EQ(core.complete(id, first.attempt_id, false, "boom"), CompletionResult::kAccepted);
  EXPECT_EQ(state(id), JobState::kPending);
  EXPECT_EQ(core.status(id)->retries_used, 1u);

  const auto second = schedule_one();
  EXPECT_NE(second.attempt_id, first.attempt_id);
  core.complete(id, second.attempt_id, false, "boom");
  EXPECT_EQ(state(id), JobState::kFailed);
  EXPECT_EQ(free_cores(), 4u);
}

TEST_F(SchedulerCoreTest, RepeatedFailureReportUsesOnlyOneRetry) {
  add_worker("a");
  const auto id = submit(job(1, 100, 0, 3));
  const auto a = schedule_one();
  core.complete(id, a.attempt_id, false, "");
  EXPECT_EQ(core.complete(id, a.attempt_id, false, ""), CompletionResult::kStale);
  EXPECT_EQ(core.status(id)->retries_used, 1u);
}

TEST_F(SchedulerCoreTest, FailedDeliveryReleasesWithoutUsingARetry) {
  add_worker("a");
  const auto id = submit(job(2));
  const auto a = schedule_one();
  core.assignment_failed(id, a.attempt_id);
  EXPECT_EQ(state(id), JobState::kPending);
  EXPECT_EQ(core.status(id)->retries_used, 0u);
  EXPECT_EQ(free_cores(), 4u);
  core.assignment_failed(id, a.attempt_id);  // stale: no effect
  EXPECT_EQ(free_cores(), 4u);
}

// --- Leases and failure ----------------------------------------------------

TEST_F(SchedulerCoreTest, HeartbeatKeepsTheLeaseAlive) {
  add_worker("a");
  const auto id = submit(job(1));
  schedule_one();
  for (int i = 0; i < 10; ++i) {
    clock.advance(4999ms);
    EXPECT_TRUE(core.heartbeat("a"));
    core.expire_leases();
  }
  EXPECT_EQ(state(id), JobState::kAssigned);
}

TEST_F(SchedulerCoreTest, SilentWorkerExpiresAtExactlyTheLeaseDuration) {
  add_worker("a");
  const auto id = submit(job(1));
  schedule_one();
  clock.advance(4999ms);
  core.expire_leases();
  EXPECT_EQ(state(id), JobState::kAssigned);
  clock.advance(1ms);
  core.expire_leases();
  EXPECT_EQ(state(id), JobState::kPending);
  EXPECT_EQ(core.status(id)->retries_used, 0u);
  EXPECT_FALSE(core.workers().at(0).alive);
  EXPECT_FALSE(core.heartbeat("a")) << "an expired worker must register again";
}

TEST_F(SchedulerCoreTest, UnknownWorkerHeartbeatIsRefused) {
  EXPECT_FALSE(core.heartbeat("ghost"));
}

TEST_F(SchedulerCoreTest, StaleCompletionAfterReassignmentIsRejected) {
  add_worker("a");
  const auto id = submit(job(1));
  const auto old = schedule_one();
  clock.advance(5000ms);
  core.expire_leases();
  add_worker("b");
  const auto fresh = schedule_one();
  EXPECT_EQ(fresh.worker_id, "b");

  EXPECT_EQ(core.complete(id, old.attempt_id, true, "old"), CompletionResult::kStale);
  EXPECT_EQ(state(id), JobState::kAssigned);
  EXPECT_EQ(core.complete(id, fresh.attempt_id, true, "new"), CompletionResult::kAccepted);
  EXPECT_EQ(core.status(id)->result, "new");
}

TEST_F(SchedulerCoreTest, ReRegisteringRequeuesAndResetsCapacity) {
  add_worker("a");
  const auto id = submit(job(3));
  const auto old = schedule_one();
  add_worker("a");  // restarted
  EXPECT_EQ(state(id), JobState::kPending);
  EXPECT_EQ(free_cores(), 4u);
  EXPECT_EQ(core.complete(id, old.attempt_id, true, ""), CompletionResult::kStale);
}

}  // namespace
}  // namespace ds
