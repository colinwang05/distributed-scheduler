#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace ds {

// Version 1: one shared queue guarded by a mutex. Work stealing replaces the
// internals later; the tests in thread_pool_test.cc must keep passing unchanged.
class ThreadPool {
 public:
  explicit ThreadPool(std::size_t threads);  // throws std::invalid_argument for 0
  ~ThreadPool();  // calls shutdown()

  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;

  // Safe to call from any thread, including pool threads. Throws
  // std::runtime_error after shutdown. An exception escaping a task must not
  // kill its thread.
  void submit(std::function<void()> task);

  // Runs everything already queued, then joins. Safe to call twice, or from
  // several threads at once, but never from a pool thread.
  void shutdown();

  std::size_t size() const { return size_; }

 private:
  void worker_loop();

  const std::size_t size_;
  std::mutex mutex_;
  std::condition_variable work_available_;
  std::deque<std::function<void()>> tasks_;  // guarded by mutex_
  bool stopping_ = false;                    // guarded by mutex_
  std::vector<std::thread> threads_;
  std::once_flag joined_;
};

// Runs chunk(0..count-1) on the pool with at most max_parallel in flight, then
// calls on_done exactly once, on the thread that finished the last chunk.
// Returns without waiting. Chunks must not throw. The pool must outlive the
// work. count == 0 calls on_done right away. max_parallel == 0 throws
// std::invalid_argument.
void run_chunks(ThreadPool& pool, std::size_t count, std::size_t max_parallel,
                std::function<void(std::size_t)> chunk,
                std::function<void()> on_done);

}  // namespace ds
