#pragma once

#include <cstddef>
#include <functional>
#include <memory>

namespace ds {

enum class PoolKind {
  // Version 1: one queue guarded by one mutex, shared by every thread.
  kSharedQueue,
  // Version 2: a queue per thread. A pool thread pushes and pops at the back of
  // its own queue; a thread with nothing to do steals from the front of
  // another's. Submissions from outside the pool go to the queues in turn.
  kWorkStealing,
};

// Both kinds behave the same through this interface; thread_pool_test.cc runs
// against the default. Neither promises an order between tasks.
class ThreadPool {
 public:
  // Throws std::invalid_argument for 0 threads.
  explicit ThreadPool(std::size_t threads, PoolKind kind = PoolKind::kWorkStealing);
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
  PoolKind kind() const { return kind_; }

  class Impl;  // public only so the implementations in the .cc can derive from it

 private:
  const std::size_t size_;
  const PoolKind kind_;
  std::unique_ptr<Impl> impl_;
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
