#pragma once

// Translation between the C++ types in job.h and the generated proto types.
// Values a receiver does not recognise come back as std::nullopt.

#include <optional>

#include "ds/job.h"
#include "ds/scheduler_core.h"
#include "scheduler.pb.h"

namespace ds {

v1::JobType to_proto(JobType type);
std::optional<JobType> from_proto(v1::JobType type);

v1::JobState to_proto(JobState state);
std::optional<JobState> from_proto(v1::JobState state);

v1::CompletionStatus to_proto(CompletionResult result);
std::optional<CompletionResult> from_proto(v1::CompletionStatus status);

void to_proto(const JobSpec& in, v1::JobSpec* out);
std::optional<JobSpec> from_proto(const v1::JobSpec& in);  // nullopt: unknown type

void to_proto(const JobStatus& in, v1::GetJobStatusResponse* out);
// nullopt if the job was not found. Throws std::runtime_error on an unknown state.
std::optional<JobStatus> from_proto(const v1::GetJobStatusResponse& in, JobId id);

}  // namespace ds
