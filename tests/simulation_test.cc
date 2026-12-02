// Random sequences of events on one thread with a manual clock. A seed fully
// determines the run, so any failure can be replayed exactly.
#include <gtest/gtest.h>

#include <map>
#include <random>
#include <string>
#include <vector>

#include "ds/scheduler_core.h"
#include "invariants.h"
#include "test_util.h"

namespace ds {
namespace {

using namespace std::chrono_literals;

class Simulation : public ::testing::TestWithParam<unsigned> {};

TEST_P(Simulation, InvariantsHoldAndEveryJobFinishes) {
  std::mt19937 rng(GetParam());
  // Modulo rather than std::uniform_int_distribution, whose output differs
  // between standard libraries.
  auto pick = [&](unsigned n) { return static_cast<unsigned>(rng() % n); };

  ManualClock clock;
  SchedulerConfig config;
  config.queue_order = GetParam() % 2 ? QueueOrder::kPriority : QueueOrder::kFifo;
  config.placement = GetParam() % 3 ? PlacementPolicy::kBinPacking
                                    : PlacementPolicy::kLeastLoaded;
  SchedulerCore core(config, clock);

  const std::vector<WorkerId> names{"a", "b", "c"};
  for (const auto& n : names) core.register_worker(n, {8, 8000});

  std::vector<JobId> jobs;
  std::map<JobId, Resources> requested;
  std::vector<Assignment> sent;  // includes stale ones, replayed on purpose
  std::map<JobId, int> successes;

  auto report = [&](const Assignment& a, bool ok) {
    if (core.complete(a.job_id, a.attempt_id, ok, "") == CompletionResult::kAccepted && ok)
      ++successes[a.job_id];
  };

  for (int step = 0; step < 2000; ++step) {
    SCOPED_TRACE("seed " + std::to_string(GetParam()) + " step " + std::to_string(step));
    switch (pick(8)) {
      case 0: {
        // Drawn one at a time: argument evaluation order is compiler-specific.
        const auto cores = 1 + pick(4);
        const auto memory = 100 + pick(2000);
        const auto priority = static_cast<int>(pick(5));
        const auto retries = pick(3);
        auto spec = test::job(cores, memory, priority, retries);
        spec.time_limit = Duration(pick(2) ? 0 : 500 + pick(5000));
        const auto r = core.submit(spec);
        if (r.accepted) {
          jobs.push_back(r.job_id);
          requested[r.job_id] = spec.resources;
        }
        break;
      }
      case 1:
        for (auto& a : core.schedule()) sent.push_back(a);
        break;
      case 2:
        if (!sent.empty()) report(sent[pick(sent.size())], pick(4) != 0);
        break;
      case 3:
        if (!sent.empty()) {
          const auto& a = sent[pick(sent.size())];
          core.mark_running(a.job_id, a.attempt_id);
        }
        break;
      case 4:
        if (!sent.empty()) {
          const auto& a = sent[pick(sent.size())];
          core.assignment_failed(a.job_id, a.attempt_id);
        }
        break;
      case 5:
        core.heartbeat(names[pick(names.size())]);
        break;
      case 6:
        clock.advance(Duration(pick(2000)));
        core.expire_leases();
        core.enforce_time_limits();
        break;
      case 7:
        if (pick(10) == 0) core.register_worker(names[pick(names.size())], {8, 8000});
        break;
    }
    test::check_accounting(core, jobs, requested);
    if (HasFatalFailure()) return;
  }

  // Heal the cluster and drain: no job may be lost.
  for (const auto& n : names) core.register_worker(n, {8, 8000});
  for (std::size_t round = 0; round <= jobs.size(); ++round) {
    for (const auto& a : core.schedule()) report(a, true);
  }
  for (JobId id : jobs) {
    const auto state = core.status(id)->state;
    EXPECT_TRUE(state == JobState::kSucceeded || state == JobState::kFailed) << "job " << id;
    EXPECT_EQ(successes[id], state == JobState::kSucceeded ? 1 : 0) << "job " << id;
  }
}

INSTANTIATE_TEST_SUITE_P(Seeds, Simulation, ::testing::Range(0u, 25u));

}  // namespace
}  // namespace ds
