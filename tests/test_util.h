#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>

#include "ds/job.h"

namespace ds::test {

inline JobSpec job(std::uint32_t cores, std::uint64_t memory_mb = 100,
                   int priority = 0, std::uint32_t max_retries = 0) {
  JobSpec spec;
  spec.resources = {cores, memory_mb};
  spec.priority = priority;
  spec.max_retries = max_retries;
  return spec;
}

// One-shot signal. Tests wait on events, never on fixed sleeps. The timeout
// only exists so that a broken implementation fails instead of hanging.
class Event {
 public:
  void set() {
    std::lock_guard lock(mutex_);
    set_ = true;
    cv_.notify_all();
  }
  bool wait(std::chrono::seconds timeout = std::chrono::seconds(5)) {
    std::unique_lock lock(mutex_);
    return cv_.wait_for(lock, timeout, [this] { return set_; });
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool set_ = false;
};

}  // namespace ds::test
