#include <gtest/gtest.h>

#include <vector>

#include "ds/job_queue.h"

namespace ds {
namespace {

std::vector<JobId> ids(const JobQueue& queue) {
  std::vector<JobId> out;
  for (const auto& j : queue.ordered()) out.push_back(j.id);
  return out;
}

TEST(JobQueue, FifoIgnoresPriority) {
  JobQueue q(QueueOrder::kFifo);
  q.push({1, 0, {}});
  q.push({2, 9, {}});
  q.push({3, 5, {}});
  EXPECT_EQ(ids(q), (std::vector<JobId>{1, 2, 3}));
}

TEST(JobQueue, PriorityOrdersHighestFirstThenOldest) {
  JobQueue q(QueueOrder::kPriority);
  q.push({1, 0, {}});
  q.push({2, 9, {}});
  q.push({3, 5, {}});
  q.push({4, 9, {}});
  EXPECT_EQ(ids(q), (std::vector<JobId>{2, 4, 3, 1}));
}

TEST(JobQueue, RequeuedJobRegainsItsPlace) {
  JobQueue q(QueueOrder::kFifo);
  q.push({1, 0, {}});
  q.push({2, 0, {}});
  ASSERT_TRUE(q.remove(1));
  q.push({1, 0, {}});
  EXPECT_EQ(ids(q), (std::vector<JobId>{1, 2}));
}

TEST(JobQueue, PushingAQueuedIdReplacesIt) {
  JobQueue q(QueueOrder::kPriority);
  q.push({1, 0, {}});
  q.push({2, 5, {}});
  q.push({1, 9, {}});
  EXPECT_EQ(q.size(), 2u);
  EXPECT_EQ(ids(q), (std::vector<JobId>{1, 2}));
}

TEST(JobQueue, RemoveReportsMissingJobs) {
  JobQueue q(QueueOrder::kFifo);
  q.push({1, 0, {}});
  EXPECT_FALSE(q.remove(99));
  EXPECT_TRUE(q.remove(1));
  EXPECT_FALSE(q.remove(1));
  EXPECT_EQ(q.size(), 0u);
}

}  // namespace
}  // namespace ds
