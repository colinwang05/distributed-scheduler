#pragma once

#include <gtest/gtest.h>

#include <map>
#include <vector>

#include "ds/scheduler_core.h"

namespace ds::test {

// Must hold between any two calls, whatever order they happened in: each
// worker's free resources equal its capacity minus the jobs placed on it.
// Call only while no other thread is changing the scheduler.
inline void check_accounting(const SchedulerCore& core, const std::vector<JobId>& jobs,
                             const std::map<JobId, Resources>& requested) {
  std::map<WorkerId, Resources> used;
  for (JobId id : jobs) {
    const auto s = core.status(id).value();
    if (s.state != JobState::kAssigned && s.state != JobState::kRunning) continue;
    ASSERT_TRUE(s.worker.has_value()) << "job " << id;
    used[*s.worker].cpu_cores += requested.at(id).cpu_cores;
    used[*s.worker].memory_mb += requested.at(id).memory_mb;
  }
  for (const auto& w : core.workers()) {
    if (!w.alive) {
      ASSERT_EQ(used.count(w.id), 0u) << "job left on dead worker " << w.id;
      continue;
    }
    ASSERT_LE(used[w.id].cpu_cores, w.total.cpu_cores) << w.id;
    ASSERT_LE(used[w.id].memory_mb, w.total.memory_mb) << w.id;
    ASSERT_EQ(w.free.cpu_cores, w.total.cpu_cores - used[w.id].cpu_cores) << w.id;
    ASSERT_EQ(w.free.memory_mb, w.total.memory_mb - used[w.id].memory_mb) << w.id;
  }
}

}  // namespace ds::test
