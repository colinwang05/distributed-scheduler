#include "ds/jobs.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <thread>

namespace ds {
namespace {

constexpr JobType kAllTypes[] = {JobType::kSleep, JobType::kMatrixMultiply,
                                 JobType::kSort, JobType::kMonteCarlo};

std::uint64_t parse_uint(const std::string& text, std::uint64_t max, const char* what) {
  std::uint64_t value = 0;
  const char* end = text.data() + text.size();
  const auto [ptr, error] = std::from_chars(text.data(), end, value);
  if (text.empty() || error != std::errc() || ptr != end || value > max) {
    throw std::invalid_argument(std::string("invalid ") + what + ": '" + text + "'");
  }
  return value;
}

JobRun make_sleep(const JobSpec& spec) {
  constexpr std::uint64_t kOneDayMs = 24 * 60 * 60 * 1000;
  const std::chrono::milliseconds duration(
      parse_uint(spec.params, kOneDayMs, "sleep duration in milliseconds"));

  JobRun run;
  run.chunks = std::max<std::size_t>(1, spec.resources.cpu_cores);
  // Sleeps in short slices so that cancelling takes effect quickly.
  run.chunk = [duration](std::size_t, const std::atomic<bool>& cancelled) {
    constexpr std::chrono::milliseconds kSlice(10);
    const auto end = std::chrono::steady_clock::now() + duration;
    while (!cancelled) {
      const auto left = end - std::chrono::steady_clock::now();
      if (left <= std::chrono::steady_clock::duration::zero()) return;
      std::this_thread::sleep_for(std::min<std::chrono::steady_clock::duration>(left, kSlice));
    }
  };
  run.result = [duration] { return "slept " + std::to_string(duration.count()) + "ms"; };
  return run;
}

}  // namespace

const char* to_string(JobType type) {
  switch (type) {
    case JobType::kSleep: return "sleep";
    case JobType::kMatrixMultiply: return "matrix-multiply";
    case JobType::kSort: return "sort";
    case JobType::kMonteCarlo: return "monte-carlo";
  }
  return "unknown";
}

const char* to_string(JobState state) {
  switch (state) {
    case JobState::kPending: return "PENDING";
    case JobState::kAssigned: return "ASSIGNED";
    case JobState::kRunning: return "RUNNING";
    case JobState::kSucceeded: return "SUCCEEDED";
    case JobState::kFailed: return "FAILED";
  }
  return "UNKNOWN";
}

std::optional<JobType> parse_job_type(std::string_view name) {
  for (JobType type : kAllTypes) {
    if (name == to_string(type)) return type;
  }
  return std::nullopt;
}

JobRun make_job(const JobSpec& spec) {
  if (spec.type == JobType::kSleep) return make_sleep(spec);
  throw std::invalid_argument(std::string(to_string(spec.type)) +
                              " jobs are not implemented yet");
}

}  // namespace ds
