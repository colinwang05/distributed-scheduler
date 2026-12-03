#include "ds/convert.h"

#include <algorithm>
#include <stdexcept>

namespace ds {

v1::JobType to_proto(JobType type) {
  switch (type) {
    case JobType::kSleep: return v1::JOB_TYPE_SLEEP;
    case JobType::kMatrixMultiply: return v1::JOB_TYPE_MATRIX_MULTIPLY;
    case JobType::kSort: return v1::JOB_TYPE_SORT;
    case JobType::kMonteCarlo: return v1::JOB_TYPE_MONTE_CARLO;
  }
  return v1::JOB_TYPE_UNSPECIFIED;
}

std::optional<JobType> from_proto(v1::JobType type) {
  switch (type) {
    case v1::JOB_TYPE_SLEEP: return JobType::kSleep;
    case v1::JOB_TYPE_MATRIX_MULTIPLY: return JobType::kMatrixMultiply;
    case v1::JOB_TYPE_SORT: return JobType::kSort;
    case v1::JOB_TYPE_MONTE_CARLO: return JobType::kMonteCarlo;
    default: return std::nullopt;
  }
}

v1::JobState to_proto(JobState state) {
  switch (state) {
    case JobState::kPending: return v1::JOB_STATE_PENDING;
    case JobState::kAssigned: return v1::JOB_STATE_ASSIGNED;
    case JobState::kRunning: return v1::JOB_STATE_RUNNING;
    case JobState::kSucceeded: return v1::JOB_STATE_SUCCEEDED;
    case JobState::kFailed: return v1::JOB_STATE_FAILED;
  }
  return v1::JOB_STATE_UNSPECIFIED;
}

std::optional<JobState> from_proto(v1::JobState state) {
  switch (state) {
    case v1::JOB_STATE_PENDING: return JobState::kPending;
    case v1::JOB_STATE_ASSIGNED: return JobState::kAssigned;
    case v1::JOB_STATE_RUNNING: return JobState::kRunning;
    case v1::JOB_STATE_SUCCEEDED: return JobState::kSucceeded;
    case v1::JOB_STATE_FAILED: return JobState::kFailed;
    default: return std::nullopt;
  }
}

v1::CompletionStatus to_proto(CompletionResult result) {
  switch (result) {
    case CompletionResult::kAccepted: return v1::COMPLETION_STATUS_ACCEPTED;
    case CompletionResult::kDuplicate: return v1::COMPLETION_STATUS_DUPLICATE;
    case CompletionResult::kStale: return v1::COMPLETION_STATUS_STALE;
    case CompletionResult::kUnknownJob: return v1::COMPLETION_STATUS_UNKNOWN_JOB;
  }
  return v1::COMPLETION_STATUS_UNSPECIFIED;
}

std::optional<CompletionResult> from_proto(v1::CompletionStatus status) {
  switch (status) {
    case v1::COMPLETION_STATUS_ACCEPTED: return CompletionResult::kAccepted;
    case v1::COMPLETION_STATUS_DUPLICATE: return CompletionResult::kDuplicate;
    case v1::COMPLETION_STATUS_STALE: return CompletionResult::kStale;
    case v1::COMPLETION_STATUS_UNKNOWN_JOB: return CompletionResult::kUnknownJob;
    default: return std::nullopt;
  }
}

void to_proto(const JobSpec& in, v1::JobSpec* out) {
  out->set_request_id(in.request_id);
  out->set_type(to_proto(in.type));
  out->set_params(in.params);
  out->mutable_resources()->set_cpu_cores(in.resources.cpu_cores);
  out->mutable_resources()->set_memory_mb(in.resources.memory_mb);
  out->set_priority(in.priority);
  out->set_max_retries(in.max_retries);
  const auto limit = std::max<std::int64_t>(0, in.time_limit.count());
  out->set_time_limit_ms(static_cast<std::uint64_t>(limit));
}

std::optional<JobSpec> from_proto(const v1::JobSpec& in) {
  const auto type = from_proto(in.type());
  if (!type) return std::nullopt;
  JobSpec out;
  out.request_id = in.request_id();
  out.type = *type;
  out.params = in.params();
  out.resources = {in.resources().cpu_cores(), in.resources().memory_mb()};
  out.priority = in.priority();
  out.max_retries = in.max_retries();
  out.time_limit = std::chrono::milliseconds(static_cast<std::int64_t>(in.time_limit_ms()));
  return out;
}

void to_proto(const JobStatus& in, v1::GetJobStatusResponse* out) {
  out->set_found(true);
  out->set_state(to_proto(in.state));
  out->set_attempt_id(in.attempt_id);
  out->set_worker_id(in.worker.value_or(""));
  out->set_retries_used(in.retries_used);
  out->set_worker_losses(in.worker_losses);
  out->set_result(in.result);
}

std::optional<JobStatus> from_proto(const v1::GetJobStatusResponse& in, JobId id) {
  if (!in.found()) return std::nullopt;
  const auto state = from_proto(in.state());
  if (!state) throw std::runtime_error("scheduler sent an unknown job state");
  JobStatus out;
  out.id = id;
  out.state = *state;
  out.attempt_id = in.attempt_id();
  if (!in.worker_id().empty()) out.worker = in.worker_id();
  out.retries_used = in.retries_used();
  out.worker_losses = in.worker_losses();
  out.result = in.result();
  return out;
}

}  // namespace ds
