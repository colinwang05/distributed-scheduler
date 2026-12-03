#pragma once

// The built-in job types, and how a worker runs each one.

#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

#include "ds/job.h"

namespace ds {

const char* to_string(JobType type);    // "sleep", "matrix-multiply", ...
const char* to_string(JobState state);  // "PENDING", "RUNNING", ...
std::optional<JobType> parse_job_type(std::string_view name);

// A job split into chunks that can run in parallel.
struct JobRun {
  std::size_t chunks = 0;
  std::function<void(std::size_t)> chunk;  // must not throw
  std::function<std::string()> result;    // called once, after every chunk
};

// Throws std::invalid_argument for bad params or a type not implemented yet.
//
// kSleep: params is a whole number of milliseconds, at most one day, e.g.
// "500". One chunk per reserved core, each sleeping that long, so the job holds
// all its cores for the duration.
JobRun make_job(const JobSpec& spec);

}  // namespace ds
