#include "ds/thread_pool.h"

#include <algorithm>
#include <atomic>
#include <memory>
#include <stdexcept>

namespace ds {

ThreadPool::ThreadPool(std::size_t threads) : size_(threads) {
  if (threads == 0) throw std::invalid_argument("ThreadPool needs at least one thread");
  threads_.reserve(threads);
  try {
    for (std::size_t i = 0; i < threads; ++i) {
      threads_.emplace_back([this] { worker_loop(); });
    }
  } catch (...) {
    shutdown();  // the destructor won't run, so join what was started
    throw;
  }
}

ThreadPool::~ThreadPool() { shutdown(); }

void ThreadPool::submit(std::function<void()> task) {
  {
    std::lock_guard lock(mutex_);
    if (stopping_) throw std::runtime_error("ThreadPool is shut down");
    tasks_.push_back(std::move(task));
  }
  work_available_.notify_one();  // after unlocking, so the woken thread can lock
}

void ThreadPool::shutdown() {
  std::call_once(joined_, [this] {
    {
      std::lock_guard lock(mutex_);
      stopping_ = true;
    }
    work_available_.notify_all();
    for (std::thread& t : threads_) t.join();
  });
}

void ThreadPool::worker_loop() {
  for (;;) {
    std::function<void()> task;
    {
      std::unique_lock lock(mutex_);
      work_available_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
      if (tasks_.empty()) return;  // stopping, and nothing left to run
      task = std::move(tasks_.front());
      tasks_.pop_front();
    }
    try {
      task();  // run without the lock, so other threads keep taking tasks
    } catch (...) {
      // Swallowed to keep the thread alive. Job code reports its own errors.
    }
  }
}

void run_chunks(ThreadPool& pool, std::size_t count, std::size_t max_parallel,
                std::function<void(std::size_t)> chunk, std::function<void()> on_done) {
  if (max_parallel == 0) throw std::invalid_argument("max_parallel must be at least 1");
  if (count == 0) {
    on_done();
    return;
  }

  // Shared by the runners and freed when the last one finishes.
  struct State {
    std::function<void(std::size_t)> chunk;
    std::function<void()> on_done;
    std::size_t count = 0;
    std::atomic<std::size_t> next{0};      // next chunk index to claim
    std::atomic<std::size_t> finished{0};  // chunks completed
  };
  auto state = std::make_shared<State>();
  state->chunk = std::move(chunk);
  state->on_done = std::move(on_done);
  state->count = count;

  // One runner per reserved core. Each claims chunks until none are left, so
  // at most max_parallel chunks run at once and nothing waits on anything.
  const std::size_t runners = std::min(count, max_parallel);
  for (std::size_t r = 0; r < runners; ++r) {
    pool.submit([state] {
      for (std::size_t i = state->next++; i < state->count; i = state->next++) {
        state->chunk(i);
        if (++state->finished == state->count) state->on_done();
      }
    });
  }
}

}  // namespace ds
