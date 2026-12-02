#include "ds/job_queue.h"

#include "ds/not_implemented.h"

namespace ds {

void JobQueue::push(const QueuedJob&) { throw NotImplemented("JobQueue::push"); }

bool JobQueue::remove(JobId) { throw NotImplemented("JobQueue::remove"); }

std::vector<QueuedJob> JobQueue::ordered() const {
  throw NotImplemented("JobQueue::ordered");
}

std::size_t JobQueue::size() const { throw NotImplemented("JobQueue::size"); }

}  // namespace ds
