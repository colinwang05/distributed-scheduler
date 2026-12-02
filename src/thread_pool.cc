#include "ds/thread_pool.h"

#include "ds/not_implemented.h"

namespace ds {

ThreadPool::ThreadPool(std::size_t threads) : size_(threads) {}

ThreadPool::~ThreadPool() { shutdown(); }

void ThreadPool::submit(std::function<void()>) {
  throw NotImplemented("ThreadPool::submit");
}

// No-op until implemented: the destructor calls it, so it must not throw.
void ThreadPool::shutdown() {}

void run_chunks(ThreadPool&, std::size_t, std::size_t,
                std::function<void(std::size_t)>, std::function<void()>) {
  throw NotImplemented("run_chunks");
}

}  // namespace ds
