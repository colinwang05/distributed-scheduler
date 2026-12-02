#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace ds {

using JobId = std::uint64_t;
using AttemptId = std::uint64_t;
using WorkerId = std::string;

enum class JobType { kSleep, kMatrixMultiply, kSort, kMonteCarlo };

enum class JobState { kPending, kAssigned, kRunning, kSucceeded, kFailed };

struct Resources {
  std::uint32_t cpu_cores = 0;
  std::uint64_t memory_mb = 0;

  bool fits_in(const Resources& available) const {
    return cpu_cores <= available.cpu_cores && memory_mb <= available.memory_mb;
  }
  bool operator==(const Resources&) const = default;
};

struct JobSpec {
  std::string request_id;  // empty means "never deduplicate"
  JobType type = JobType::kSleep;
  std::string params;
  Resources resources;
  int priority = 0;  // higher runs first
  std::uint32_t max_retries = 0;
  std::chrono::milliseconds time_limit{0};  // per attempt; 0 means none
};

struct JobStatus {
  JobId id = 0;
  JobState state = JobState::kPending;
  AttemptId attempt_id = 0;  // 0 until first assignment
  std::optional<WorkerId> worker;
  std::uint32_t retries_used = 0;
  std::uint32_t worker_losses = 0;  // attempts voided by losing the worker
  std::string result;
};

struct Assignment {
  JobId job_id = 0;
  AttemptId attempt_id = 0;
  WorkerId worker_id;
  JobSpec spec;
};

struct WorkerInfo {
  WorkerId id;
  Resources total;
  Resources free;
  bool alive = true;
};

}  // namespace ds
