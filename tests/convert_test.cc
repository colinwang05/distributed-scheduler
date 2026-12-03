#include <gtest/gtest.h>

#include "ds/convert.h"

namespace ds {
namespace {

using namespace std::chrono_literals;

TEST(Convert, JobSpecRoundTrip) {
  JobSpec in;
  in.request_id = "req-1";
  in.type = JobType::kMonteCarlo;
  in.params = "1000";
  in.resources = {3, 2048};
  in.priority = -2;
  in.max_retries = 4;
  in.time_limit = 1500ms;

  v1::JobSpec wire;
  to_proto(in, &wire);
  const auto out = from_proto(wire).value();
  EXPECT_EQ(out.request_id, in.request_id);
  EXPECT_EQ(out.type, in.type);
  EXPECT_EQ(out.params, in.params);
  EXPECT_EQ(out.resources, in.resources);
  EXPECT_EQ(out.priority, in.priority);
  EXPECT_EQ(out.max_retries, in.max_retries);
  EXPECT_EQ(out.time_limit, in.time_limit);
}

TEST(Convert, UnspecifiedJobTypeIsRejected) {
  EXPECT_FALSE(from_proto(v1::JobSpec()).has_value());
}

TEST(Convert, EveryEnumValueRoundTrips) {
  for (auto t : {JobType::kSleep, JobType::kMatrixMultiply, JobType::kSort, JobType::kMonteCarlo})
    EXPECT_EQ(from_proto(to_proto(t)), t);
  for (auto s : {JobState::kPending, JobState::kAssigned, JobState::kRunning,
                 JobState::kSucceeded, JobState::kFailed})
    EXPECT_EQ(from_proto(to_proto(s)), s);
  for (auto r : {CompletionResult::kAccepted, CompletionResult::kDuplicate,
                 CompletionResult::kStale, CompletionResult::kUnknownJob})
    EXPECT_EQ(from_proto(to_proto(r)), r);
  EXPECT_FALSE(from_proto(v1::JOB_STATE_UNSPECIFIED).has_value());
  EXPECT_FALSE(from_proto(v1::COMPLETION_STATUS_UNSPECIFIED).has_value());
}

TEST(Convert, JobStatusRoundTrip) {
  JobStatus in;
  in.id = 9;
  in.state = JobState::kRunning;
  in.attempt_id = 12;
  in.worker = "a";
  in.retries_used = 1;
  in.worker_losses = 2;
  in.result = "partial";

  v1::GetJobStatusResponse wire;
  to_proto(in, &wire);
  const auto out = from_proto(wire, 9).value();
  EXPECT_EQ(out.id, 9u);
  EXPECT_EQ(out.state, in.state);
  EXPECT_EQ(out.attempt_id, in.attempt_id);
  EXPECT_EQ(out.worker, in.worker);
  EXPECT_EQ(out.retries_used, in.retries_used);
  EXPECT_EQ(out.worker_losses, in.worker_losses);
  EXPECT_EQ(out.result, in.result);
}

TEST(Convert, MissingWorkerAndNotFound) {
  JobStatus pending;
  v1::GetJobStatusResponse wire;
  to_proto(pending, &wire);
  EXPECT_FALSE(from_proto(wire, 1)->worker.has_value());
  EXPECT_FALSE(from_proto(v1::GetJobStatusResponse(), 1).has_value());
}

}  // namespace
}  // namespace ds
