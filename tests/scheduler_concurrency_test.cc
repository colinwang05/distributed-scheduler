// Thread interleaving differs on every run, so these tests assert only what must
// be true under every interleaving. Never assert which thread or job went first.
#include <gtest/gtest.h>

#include <atomic>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

#include "ds/scheduler_core.h"
#include "invariants.h"
#include "test_util.h"

namespace ds {
namespace {

using namespace std::chrono_literals;

TEST(SchedulerConcurrency, ParallelSubmitsGetUniqueIds) {
  ManualClock clock;
  SchedulerCore core({}, clock);
  core.register_worker("a", {4, 8000});

  std::mutex mutex;
  std::set<JobId> ids;
  std::vector<std::thread> threads;
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&] {
      for (int i = 0; i < 200; ++i) {
        const auto r = core.submit(test::job(1));
        std::lock_guard lock(mutex);
        EXPECT_TRUE(ids.insert(r.job_id).second);
      }
    });
  }
  for (auto& t : threads) t.join();
  EXPECT_EQ(ids.size(), 1600u);
}

TEST(SchedulerConcurrency, RacingRetriesOfOneRequestCreateOneJob) {
  ManualClock clock;
  SchedulerCore core({}, clock);
  core.register_worker("a", {4, 8000});
  auto spec = test::job(1);
  spec.request_id = "same";

  std::vector<JobId> got(16);
  std::vector<std::thread> threads;
  for (std::size_t t = 0; t < got.size(); ++t)
    threads.emplace_back([&, t] { got[t] = core.submit(spec).job_id; });
  for (auto& t : threads) t.join();
  for (JobId id : got) EXPECT_EQ(id, got.front());
}

TEST(SchedulerConcurrency, RacingDuplicateCompletionsAcceptExactlyOne) {
  ManualClock clock;
  SchedulerCore core({}, clock);
  core.register_worker("a", {4, 8000});

  for (int round = 0; round < 100; ++round) {
    core.submit(test::job(4));
    const auto assigned = core.schedule();
    ASSERT_EQ(assigned.size(), 1u);
    const auto a = assigned.front();

    std::atomic<int> accepted{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t)
      threads.emplace_back([&] {
        if (core.complete(a.job_id, a.attempt_id, true, "") == CompletionResult::kAccepted)
          ++accepted;
      });
    for (auto& t : threads) t.join();
    ASSERT_EQ(accepted, 1);
    ASSERT_EQ(core.workers().at(0).free.cpu_cores, 4u);
  }
}

TEST(SchedulerConcurrency, ParallelSchedulersNeverOversubscribe) {
  constexpr int kProducers = 4, kJobsEach = 250, kTotal = kProducers * kJobsEach;
  ManualClock clock;  // frozen, so no lease can expire
  SchedulerCore core({}, clock);
  const std::vector<WorkerId> names{"a", "b", "c", "d"};
  for (const auto& n : names) core.register_worker(n, {4, 8000});

  // Tracked from the outside, independently of the scheduler's own books.
  std::map<WorkerId, std::atomic<int>> in_use;
  for (const auto& n : names) in_use[n] = 0;

  std::atomic<int> finished{0};
  const auto deadline = std::chrono::steady_clock::now() + 30s;

  std::vector<std::thread> threads;
  for (int p = 0; p < kProducers; ++p)
    threads.emplace_back([&] {
      for (int i = 0; i < kJobsEach; ++i) core.submit(test::job(1 + i % 3));
    });
  for (int s = 0; s < 4; ++s)
    threads.emplace_back([&] {
      while (finished < kTotal && std::chrono::steady_clock::now() < deadline) {
        const auto batch = core.schedule();
        for (const auto& a : batch) {
          const int cores = static_cast<int>(a.spec.resources.cpu_cores);
          EXPECT_LE(in_use.at(a.worker_id).fetch_add(cores) + cores, 4);
        }
        for (const auto& a : batch) {
          in_use.at(a.worker_id) -= static_cast<int>(a.spec.resources.cpu_cores);
          if (core.complete(a.job_id, a.attempt_id, true, "") == CompletionResult::kAccepted)
            ++finished;
        }
        std::this_thread::yield();
      }
    });
  for (auto& t : threads) t.join();

  EXPECT_EQ(finished, kTotal);
  for (const auto& w : core.workers()) EXPECT_EQ(w.free, w.total) << w.id;
}

TEST(SchedulerConcurrency, ExpiryRacingCompletionKeepsBooksStraight) {
  for (int round = 0; round < 200; ++round) {
    ManualClock clock;
    SchedulerCore core({}, clock);
    core.register_worker("a", {4, 8000});
    const auto spec = test::job(2);
    const auto id = core.submit(spec).job_id;
    const auto assigned = core.schedule();
    ASSERT_EQ(assigned.size(), 1u);
    const auto a = assigned.front();
    clock.advance(5000ms);

    CompletionResult result{};
    std::thread expirer([&] { core.expire_leases(); });
    std::thread reporter([&] { result = core.complete(id, a.attempt_id, true, ""); });
    expirer.join();
    reporter.join();

    // Either order is legal, but the outcome must match whichever one won.
    const auto state = core.status(id)->state;
    if (result == CompletionResult::kAccepted) {
      ASSERT_EQ(state, JobState::kSucceeded);
    } else {
      ASSERT_EQ(result, CompletionResult::kStale);
      ASSERT_EQ(state, JobState::kPending);
    }
    test::check_accounting(core, {id}, {{id, spec.resources}});
  }
}

}  // namespace
}  // namespace ds
