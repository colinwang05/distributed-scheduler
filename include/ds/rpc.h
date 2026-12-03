#pragma once

#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <string>

#include <grpcpp/client_context.h>

#include "ds/clock.h"

namespace ds {

// Every outgoing call gets a deadline, so a dead peer can't hang a thread.
inline void set_timeout(grpc::ClientContext& context, Duration timeout) {
  context.set_deadline(std::chrono::system_clock::now() + timeout);
}

// Turned off by tests to keep their output readable.
inline std::atomic<bool>& logging_enabled() {
  static std::atomic<bool> enabled{true};
  return enabled;
}

// Writes one line to stderr. Safe to call from any thread.
inline void log_line(const std::string& message) {
  if (!logging_enabled()) return;
  static std::mutex mutex;
  std::lock_guard lock(mutex);
  std::cerr << message << '\n';
}

}  // namespace ds
