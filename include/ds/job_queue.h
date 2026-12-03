#pragma once

#include <cstddef>
#include <set>
#include <unordered_map>
#include <vector>

#include "ds/clock.h"
#include "ds/job.h"

namespace ds {

enum class QueueOrder { kFifo, kPriority };

struct QueuedJob {
  JobId id = 0;  // ids increase with submission order
  int priority = 0;
  TimePoint submitted_at{};
};

// Pending jobs. Not thread-safe: SchedulerCore guards it with its own mutex.
class JobQueue {
 public:
  explicit JobQueue(QueueOrder order) : jobs_(Before{order}) {}

  void push(const QueuedJob& job);  // replaces the entry if id is queued
  bool remove(JobId id);  // false if not queued

  // kFifo: ascending id. kPriority: descending priority, then ascending id.
  // A requeued job keeps its id, so it regains its original place.
  std::vector<QueuedJob> ordered() const;

  std::size_t size() const;

 private:
  // True if a should be scheduled before b.
  struct Before {
    QueueOrder order;
    bool operator()(const QueuedJob& a, const QueuedJob& b) const;
  };

  std::set<QueuedJob, Before> jobs_;             // kept in scheduling order
  std::unordered_map<JobId, QueuedJob> by_id_;  // finds an entry to remove
};

}  // namespace ds
