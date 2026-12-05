// ThreadPool benchmarks: the shared-queue pool against the work-stealing pool.
//
// Set DS_POOL=shared or DS_POOL=stealing (the default) to pick the pool, so
// both runs have the same benchmark names and compare.py can match them.
//
// Work happens on pool threads, so every benchmark measures wall-clock time
// (UseRealTime). Build in Release; Debug timings are meaningless.
#include <benchmark/benchmark.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "ds/jobs.h"
#include "ds/thread_pool.h"

namespace ds {
namespace {

PoolKind pool_kind() {
  const char* name = std::getenv("DS_POOL");
  return name && std::string(name) == "shared" ? PoolKind::kSharedQueue
                                                : PoolKind::kWorkStealing;
}

std::unique_ptr<ThreadPool> make_pool(std::size_t threads) {
  return std::make_unique<ThreadPool>(threads, pool_kind());
}

// Waits until count_down() has been called `count` times.
class Latch {
 public:
  explicit Latch(std::int64_t count) : left_(count) {}
  void count_down() {
    if (--left_ == 0) {
      std::lock_guard lock(mutex_);
      done_ = true;
      cv_.notify_all();
    }
  }
  void wait() {
    std::unique_lock lock(mutex_);
    cv_.wait(lock, [this] { return done_; });
  }

 private:
  std::atomic<std::int64_t> left_;
  std::mutex mutex_;
  std::condition_variable cv_;
  bool done_ = false;
};

// Busy work the compiler can't remove: about 1ns per iteration.
void spin(int iterations) {
  std::uint64_t x = 1;
  for (int i = 0; i < iterations; ++i) {
    x = x * 6364136223846793005ULL + 1442695040888963407ULL;
    benchmark::DoNotOptimize(x);
  }
}

constexpr int kTinyWork = 50;      // ~50ns: scheduling overhead dominates
constexpr int kMediumWork = 10000;  // ~10us

// --- Where work stealing should help: many tiny tasks ----------------------

// Fork/join: each task spawns two children until `depth`, like a parallel
// divide-and-conquer. Every submit comes from a pool thread.
void spawn_tree(ThreadPool& pool, int depth, Latch& latch) {
  if (depth > 0) {
    pool.submit([&pool, depth, &latch] { spawn_tree(pool, depth - 1, latch); });
    pool.submit([&pool, depth, &latch] { spawn_tree(pool, depth - 1, latch); });
  }
  spin(kTinyWork);
  latch.count_down();
}

void BM_ForkJoinTree(benchmark::State& state) {
  const auto pool = make_pool(state.range(0));
  constexpr int kDepth = 16;
  constexpr std::int64_t kTasks = (std::int64_t{2} << kDepth) - 1;
  for (auto _ : state) {
    Latch latch(kTasks);
    pool->submit([&] { spawn_tree(*pool, kDepth, latch); });
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations() * kTasks);
}

// Each pool thread submits a burst of tiny tasks, all from inside the pool.
void BM_TinyTasksFromPoolThreads(benchmark::State& state) {
  const std::size_t threads = state.range(0);
  const auto pool = make_pool(threads);
  constexpr int kPerSeed = 20000;
  const std::int64_t total = static_cast<std::int64_t>(threads) * kPerSeed;
  for (auto _ : state) {
    Latch latch(total);
    for (std::size_t s = 0; s < threads; ++s) {
      pool->submit([&] {
        for (int i = 0; i < kPerSeed; ++i) {
          pool->submit([&] {
            spin(kTinyWork);
            latch.count_down();
          });
        }
      });
    }
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations() * total);
}

// Four threads outside the pool submit tiny tasks at once.
void BM_TinyTasksFromOutside(benchmark::State& state) {
  const auto pool = make_pool(state.range(0));
  constexpr int kProducers = 4;
  constexpr int kPerProducer = 20000;
  constexpr std::int64_t kTotal = kProducers * kPerProducer;
  for (auto _ : state) {
    Latch latch(kTotal);
    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
      producers.emplace_back([&] {
        for (int i = 0; i < kPerProducer; ++i) {
          pool->submit([&] {
            spin(kTinyWork);
            latch.count_down();
          });
        }
      });
    }
    for (auto& t : producers) t.join();
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations() * kTotal);
}

// --- Where it should make little difference --------------------------------

// One pool thread creates all the work, so with stealing the other threads
// must take it from that one thread's queue. The shared queue spreads it for free.
void BM_OneSpawnerMediumTasks(benchmark::State& state) {
  const auto pool = make_pool(state.range(0));
  constexpr int kTasks = 4000;
  for (auto _ : state) {
    Latch latch(kTasks);
    pool->submit([&] {
      for (int i = 0; i < kTasks; ++i) {
        pool->submit([&] {
          spin(kMediumWork);
          latch.count_down();
        });
      }
    });
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations() * kTasks);
}

// Medium tasks submitted from outside: the work dwarfs the queueing cost.
void BM_MediumTasksFromOutside(benchmark::State& state) {
  const auto pool = make_pool(state.range(0));
  constexpr int kTasks = 4000;
  for (auto _ : state) {
    Latch latch(kTasks);
    for (int i = 0; i < kTasks; ++i) {
      pool->submit([&] {
        spin(kMediumWork);
        latch.count_down();
      });
    }
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations() * kTasks);
}

// One task at a time on an idle pool: the cost of waking a sleeping thread.
void BM_IdleWakeLatency(benchmark::State& state) {
  const auto pool = make_pool(state.range(0));
  for (auto _ : state) {
    Latch latch(1);
    pool->submit([&] { latch.count_down(); });
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations());
}

// --- The worker's real use: jobs split by run_chunks -----------------------

JobSpec job_spec(JobType type, const char* params, std::uint32_t cores) {
  JobSpec spec;
  spec.type = type;
  spec.params = params;
  spec.resources = {cores, 100};
  return spec;
}

// Eight 2-core jobs at once on an 8-thread pool, as the worker runs them:
// run_chunks with the core reservation, chunks checking a cancel flag.
void real_jobs(benchmark::State& state, JobType type, const char* params) {
  constexpr std::size_t kThreads = 8;
  constexpr int kJobs = 8;
  constexpr std::uint32_t kCores = 2;
  const auto pool = make_pool(kThreads);
  const std::atomic<bool> cancelled{false};
  for (auto _ : state) {
    Latch latch(kJobs);
    std::vector<std::shared_ptr<JobRun>> runs;
    for (int j = 0; j < kJobs; ++j) {
      auto run = std::make_shared<JobRun>(make_job(job_spec(type, params, kCores)));
      runs.push_back(run);
      run_chunks(
          *pool, run->chunks, kCores, [run, &cancelled](std::size_t i) { run->chunk(i, cancelled); },
          [run, &latch] {
            benchmark::DoNotOptimize(run->result());
            latch.count_down();
          });
    }
    latch.wait();
  }
  state.SetItemsProcessed(state.iterations() * kJobs);
}

void BM_RealJobsMatrixMultiply(benchmark::State& state) {
  real_jobs(state, JobType::kMatrixMultiply, "n=256,seed=1");
}
void BM_RealJobsSort(benchmark::State& state) {
  real_jobs(state, JobType::kSort, "n=500000,seed=1");
}
void BM_RealJobsMonteCarlo(benchmark::State& state) {
  real_jobs(state, JobType::kMonteCarlo, "samples=4000000,seed=1");
}
void BM_RealJobsSleep(benchmark::State& state) {
  real_jobs(state, JobType::kSleep, "5");
}

void thread_counts(benchmark::Benchmark* b) {
  b->ArgName("threads");
  for (int threads : {1, 2, 4, 8, 12}) b->Arg(threads);
  b->UseRealTime()->Unit(benchmark::kMillisecond);
}

BENCHMARK(BM_ForkJoinTree)->Apply(thread_counts);
BENCHMARK(BM_TinyTasksFromPoolThreads)->Apply(thread_counts);
BENCHMARK(BM_TinyTasksFromOutside)->Apply(thread_counts);
BENCHMARK(BM_OneSpawnerMediumTasks)->Apply(thread_counts);
BENCHMARK(BM_MediumTasksFromOutside)->Apply(thread_counts);
BENCHMARK(BM_IdleWakeLatency)->ArgName("threads")->Arg(1)->Arg(8)->UseRealTime()->Unit(
    benchmark::kMicrosecond);
BENCHMARK(BM_RealJobsMatrixMultiply)->UseRealTime()->Unit(benchmark::kMillisecond);
BENCHMARK(BM_RealJobsSort)->UseRealTime()->Unit(benchmark::kMillisecond);
BENCHMARK(BM_RealJobsMonteCarlo)->UseRealTime()->Unit(benchmark::kMillisecond);
BENCHMARK(BM_RealJobsSleep)->UseRealTime()->Unit(benchmark::kMillisecond);

}  // namespace
}  // namespace ds

BENCHMARK_MAIN();
