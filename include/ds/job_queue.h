#pragma once

#include <cstddef>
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
  explicit JobQueue(QueueOrder order) : order_(order) {}

  void push(const QueuedJob& job);
  bool remove(JobId id);  // false if not queued

  // kFifo: ascending id. kPriority: descending priority, then ascending id.
  // A requeued job keeps its id, so it regains its original place.
  std::vector<QueuedJob> ordered() const;

  std::size_t size() const;

 private:
  QueueOrder order_;
  std::vector<QueuedJob> jobs_;
};

}  // namespace ds
