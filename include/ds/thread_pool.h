#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace ds {

// Version 1: one shared queue. Work stealing replaces the internals later; the
// tests in thread_pool_test.cc must keep passing unchanged.
class ThreadPool {
 public:
  explicit ThreadPool(std::size_t threads);
  ~ThreadPool();  // calls shutdown()

  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;

  // Safe to call from any thread, including pool threads. Throws
  // std::runtime_error after shutdown. An exception escaping a task must not
  // kill its thread.
  void submit(std::function<void()> task);

  // Runs everything already queued, then joins. Safe to call twice.
  void shutdown();

  std::size_t size() const { return size_; }

 private:
  const std::size_t size_;
  std::mutex mutex_;
  std::condition_variable work_available_;
  std::deque<std::function<void()>> tasks_;
  std::vector<std::thread> threads_;
  bool stopping_ = false;
};

// Runs chunk(0..count-1) on the pool with at most max_parallel in flight, then
// calls on_done exactly once. Returns without waiting. Chunks must not throw.
// The pool must outlive the work. count == 0 calls on_done right away.
void run_chunks(ThreadPool& pool, std::size_t count, std::size_t max_parallel,
                std::function<void(std::size_t)> chunk,
                std::function<void()> on_done);

}  // namespace ds
