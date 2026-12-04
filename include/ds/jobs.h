#pragma once

// The built-in job types, and how a worker runs each one.

#include <atomic>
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
//
// chunk(i, cancelled) does part i. Cancellation is cooperative: a chunk that
// runs for long must check `cancelled` every few milliseconds and return early
// once it is true. A chunk may throw; the worker catches it, cancels the rest
// and reports the job as failed with the exception's message.
//
// result() is called once, only after every chunk returned without the job
// being cancelled. It may throw too.
struct JobRun {
  using Chunk = std::function<void(std::size_t, const std::atomic<bool>& cancelled)>;

  std::size_t chunks = 0;
  Chunk chunk;
  std::function<std::string()> result;
};

// Throws std::invalid_argument for bad params or a type not implemented yet.
//
// kSleep: params is a whole number of milliseconds, at most one day, e.g.
// "500". One chunk per reserved core, each sleeping that long, so the job holds
// all its cores for the duration. Stops within about 10ms of being cancelled.
JobRun make_job(const JobSpec& spec);

}  // namespace ds
