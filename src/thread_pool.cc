#include "ds/thread_pool.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace ds {

class ThreadPool::Impl {
 public:
  virtual ~Impl() = default;
  virtual void submit(std::function<void()> task) = 0;
  virtual void shutdown() = 0;
};

namespace {

void run_task(std::function<void()>& task) {
  try {
    task();
  } catch (...) {
    // Swallowed to keep the thread alive. Job code reports its own errors.
  }
}

// --- Version 1: one shared queue -------------------------------------------

class SharedQueuePool final : public ThreadPool::Impl {
 public:
  explicit SharedQueuePool(std::size_t threads) {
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

  void submit(std::function<void()> task) override {
    {
      std::lock_guard lock(mutex_);
      if (stopping_) throw std::runtime_error("ThreadPool is shut down");
      tasks_.push_back(std::move(task));
    }
    work_available_.notify_one();  // after unlocking, so the woken thread can lock
  }

  void shutdown() override {
    std::call_once(joined_, [this] {
      {
        std::lock_guard lock(mutex_);
        stopping_ = true;
      }
      work_available_.notify_all();
      for (std::thread& t : threads_) t.join();
    });
  }

 private:
  void worker_loop() {
    for (;;) {
      std::function<void()> task;
      {
        std::unique_lock lock(mutex_);
        work_available_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
        if (tasks_.empty()) return;  // stopping, and nothing left to run
        task = std::move(tasks_.front());
        tasks_.pop_front();
      }
      run_task(task);  // without the lock, so other threads keep taking tasks
    }
  }

  std::mutex mutex_;
  std::condition_variable work_available_;
  std::deque<std::function<void()>> tasks_;  // guarded by mutex_
  bool stopping_ = false;                    // guarded by mutex_
  std::vector<std::thread> threads_;
  std::once_flag joined_;
};

// --- Version 2: a queue per thread, with stealing --------------------------
//
// Each queue has its own mutex, so threads working on their own queues do not
// contend. Locks are held only to push or pop, never while running a task. The
// hot path touches no counter shared by all threads.
//
// Sleeping. A thread that finds nothing spins briefly, then takes sleep_mutex_,
// counts itself in `sleepers_` and scans every queue once more under their
// locks before waiting. A submitter pushes, then reads `sleepers_`. Both sides
// put a seq_cst fence between their write and their read, so at least one sees
// the other: the sleeper finds the task, or the submitter sees the sleeper and
// wakes one. Waking adds a signal under sleep_mutex_, so a thread that counted
// itself but has not blocked yet cannot miss it.
//
// Shutdown. stopping_ is set under sleep_mutex_, and submit checks it under the
// queue's lock. A thread exits only after it has seen stopping_ and then found
// every queue empty under their locks; any later push sees stopping_ and
// throws. So every submit that returned is run.

// Which pool and queue the current thread belongs to, if any.
thread_local const void* t_pool = nullptr;
thread_local std::size_t t_index = 0;
// Where this thread's next outside submission goes. Per thread, so producers
// don't contend on a shared counter; seeded so they start in different places.
thread_local std::size_t t_next_queue = std::hash<std::thread::id>{}(std::this_thread::get_id());

class StealingPool final : public ThreadPool::Impl {
 public:
  explicit StealingPool(std::size_t threads) {
    queues_.reserve(threads);
    for (std::size_t i = 0; i < threads; ++i) queues_.push_back(std::make_unique<Queue>());
    threads_.reserve(threads);
    try {
      for (std::size_t i = 0; i < threads; ++i) {
        threads_.emplace_back([this, i] { worker_loop(i); });
      }
    } catch (...) {
      shutdown();
      throw;
    }
  }

  void submit(std::function<void()> task) override {
    // A pool thread keeps its own work; outside submissions take turns.
    const std::size_t index = t_pool == this ? t_index : t_next_queue++ % queues_.size();
    Queue& queue = *queues_[index];
    {
      std::lock_guard lock(queue.mutex);
      if (stopping_.load()) throw std::runtime_error("ThreadPool is shut down");
      queue.tasks.push_back(std::move(task));
      queue.size.store(queue.tasks.size(), std::memory_order_relaxed);
    }
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (sleepers_.load(std::memory_order_relaxed) > 0) {
      {
        std::lock_guard lock(sleep_mutex_);
        if (signals_ < sleepers_.load(std::memory_order_relaxed)) ++signals_;
      }
      wake_.notify_one();
    }
  }

  void shutdown() override {
    std::call_once(joined_, [this] {
      {
        std::lock_guard lock(sleep_mutex_);
        stopping_ = true;
      }
      wake_.notify_all();
      for (std::thread& t : threads_) t.join();
    });
  }

 private:
  // On its own cache line, so threads using neighbouring queues don't slow
  // each other down.
  struct alignas(64) Queue {
    std::mutex mutex;
    std::deque<std::function<void()>> tasks;  // guarded by mutex
    // tasks.size(), readable without the lock to skip empty queues. Only a
    // hint: the scans that decide whether to sleep or exit ignore it.
    std::atomic<std::size_t> size{0};
  };

  // Own queue first, newest task (its data is likely still in cache); then the
  // oldest task of each other queue, starting with the next one along.
  bool take(std::size_t self, std::function<void()>& out, bool use_hints) {
    const std::size_t n = queues_.size();
    for (std::size_t k = 0; k < n; ++k) {
      Queue& queue = *queues_[(self + k) % n];
      if (use_hints && queue.size.load(std::memory_order_relaxed) == 0) continue;
      std::lock_guard lock(queue.mutex);
      if (queue.tasks.empty()) continue;
      if (k == 0) {
        out = std::move(queue.tasks.back());
        queue.tasks.pop_back();
      } else {
        out = std::move(queue.tasks.front());
        queue.tasks.pop_front();
      }
      queue.size.store(queue.tasks.size(), std::memory_order_relaxed);
      return true;
    }
    return false;
  }

  void worker_loop(std::size_t self) {
    constexpr int kSpins = 16;  // yields before sleeping, to ride out short gaps
    t_pool = this;
    t_index = self;
    std::function<void()> task;
    for (;;) {
      bool found = take(self, task, true);
      for (int i = 0; !found && i < kSpins; ++i) {
        std::this_thread::yield();
        found = take(self, task, true);
      }
      if (!found) found = sleep_until_work(self, task);
      if (!found) return;  // stopping, and nothing left
      run_task(task);
      task = nullptr;  // free captures now, not when the next task arrives
    }
  }

  // Returns false when the pool is stopping and every queue is empty.
  bool sleep_until_work(std::size_t self, std::function<void()>& task) {
    std::unique_lock lock(sleep_mutex_);
    sleepers_.fetch_add(1, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    for (;;) {
      const bool stopping = stopping_.load();  // read before the scan
      if (take(self, task, false)) break;
      if (stopping) {
        sleepers_.fetch_sub(1, std::memory_order_relaxed);
        return false;
      }
      wake_.wait(lock, [this] { return signals_ > 0 || stopping_.load(); });
      if (signals_ > 0) --signals_;
    }
    sleepers_.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

  std::vector<std::unique_ptr<Queue>> queues_;
  std::atomic<std::size_t> sleepers_{0};  // changed under sleep_mutex_
  std::atomic<bool> stopping_{false};     // set under sleep_mutex_
  std::mutex sleep_mutex_;
  std::condition_variable wake_;
  std::size_t signals_ = 0;  // wakeups not yet taken; guarded by sleep_mutex_
  std::vector<std::thread> threads_;
  std::once_flag joined_;
};

}  // namespace

ThreadPool::ThreadPool(std::size_t threads, PoolKind kind) : size_(threads), kind_(kind) {
  if (threads == 0) throw std::invalid_argument("ThreadPool needs at least one thread");
  if (kind == PoolKind::kSharedQueue) {
    impl_ = std::make_unique<SharedQueuePool>(threads);
  } else {
    impl_ = std::make_unique<StealingPool>(threads);
  }
}

ThreadPool::~ThreadPool() { shutdown(); }

void ThreadPool::submit(std::function<void()> task) { impl_->submit(std::move(task)); }

void ThreadPool::shutdown() { impl_->shutdown(); }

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
