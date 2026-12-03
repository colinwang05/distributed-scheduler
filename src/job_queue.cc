#include "ds/job_queue.h"

namespace ds {

bool JobQueue::Before::operator()(const QueuedJob& a, const QueuedJob& b) const {
  if (order == QueueOrder::kPriority && a.priority != b.priority) {
    return a.priority > b.priority;
  }
  return a.id < b.id;  // ids are unique, so this never ties
}

void JobQueue::push(const QueuedJob& job) {
  remove(job.id);
  jobs_.insert(job);
  by_id_.emplace(job.id, job);
}

bool JobQueue::remove(JobId id) {
  const auto it = by_id_.find(id);
  if (it == by_id_.end()) return false;
  jobs_.erase(it->second);
  by_id_.erase(it);
  return true;
}

std::vector<QueuedJob> JobQueue::ordered() const {
  return {jobs_.begin(), jobs_.end()};
}

std::size_t JobQueue::size() const { return jobs_.size(); }

}  // namespace ds
