// A real scheduler and real workers talking gRPC over localhost, in this
// process. Measures what a user of the cluster would see: throughput, how
// long a job waits to be assigned, how well the cores are used, and how long
// recovery from a dead worker takes.
//
// Each worker's make_job hook records when an assignment arrives, so no
// production code is changed to measure it. Jobs are `sleep` jobs whose
// params are "<sequence number>:<milliseconds>"; the hook strips the number.
//
// Wall-clock time is set by hand (UseManualTime), so setting up and tearing
// down clusters is not counted. Build in Release.
#include <benchmark/benchmark.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "ds/client.h"
#include "ds/jobs.h"
#include "ds/rpc.h"
#include "ds/scheduler_server.h"
#include "ds/worker.h"

namespace ds {
namespace {

using namespace std::chrono_literals;
using Steady = std::chrono::steady_clock;

double ms_between(Steady::time_point a, Steady::time_point b) {
  return std::chrono::duration<double, std::milli>(b - a).count();
}

double seconds_between(Steady::time_point a, Steady::time_point b) {
  return std::chrono::duration<double>(b - a).count();
}

// p in [0, 1]. Nearest rank, so p99 of 100 samples is the 99th smallest.
double percentile(std::vector<double> values, double p) {
  if (values.empty()) return 0;
  std::sort(values.begin(), values.end());
  const auto rank = static_cast<std::size_t>(std::ceil(p * values.size()));
  return values[std::clamp<std::size_t>(rank, 1, values.size()) - 1];
}

// When each assignment reached a worker.
class Recorder {
 public:
  struct Arrival {
    std::uint64_t seq;
    int worker;
    Steady::time_point at;
  };

  void arrived(std::uint64_t seq, int worker) {
    {
      std::lock_guard lock(mutex_);
      arrivals_.push_back({seq, worker, Steady::now()});
    }
    cv_.notify_all();
  }

  bool wait_for_count(std::size_t n, std::chrono::seconds timeout = 30s) {
    std::unique_lock lock(mutex_);
    return cv_.wait_for(lock, timeout, [&] { return arrivals_.size() >= n; });
  }

  std::vector<Arrival> take() {
    std::lock_guard lock(mutex_);
    return std::exchange(arrivals_, {});
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  std::vector<Arrival> arrivals_;
};

struct ClusterOptions {
  int workers = 4;
  std::uint32_t cores = 4;
  PlacementPolicy placement = PlacementPolicy::kLeastLoaded;
  // Production defaults, except where a benchmark changes them.
  Duration lease{5000};
  Duration heartbeat{1000};
  Duration contact_timeout{4000};
  // Worker 0 takes this long to accept each assignment.
  Duration slow_first_worker{0};
};

class Cluster {
 public:
  explicit Cluster(const ClusterOptions& options) {
    logging_enabled() = false;
    SchedulerServerConfig config;
    config.listen_address = "127.0.0.1:0";
    config.core.placement = options.placement;
    config.core.lease_duration = options.lease;
    scheduler_ = std::make_unique<SchedulerServer>(config);
    address_ = "127.0.0.1:" + std::to_string(scheduler_->start());

    for (int i = 0; i < options.workers; ++i) {
      WorkerConfig wc;
      wc.id = "w" + std::to_string(i);
      wc.capacity = {options.cores, 64000};
      wc.scheduler_address = address_;
      wc.listen_address = "127.0.0.1:0";
      wc.heartbeat_interval = options.heartbeat;
      wc.contact_timeout = options.contact_timeout;
      const Duration delay = i == 0 ? options.slow_first_worker : Duration(0);
      wc.make_job = [this, i, delay](const JobSpec& spec) {
        const auto colon = spec.params.find(':');
        recorder.arrived(std::stoull(spec.params.substr(0, colon)), i);
        if (delay > Duration(0)) std::this_thread::sleep_for(delay);
        JobSpec plain = spec;
        plain.params = spec.params.substr(colon + 1);
        return make_job(plain);
      };
      workers_.push_back(std::make_unique<Worker>(wc));
      workers_.back()->start();
    }
    const auto deadline = Steady::now() + 10s;
    for (auto& w : workers_) {
      while (!w->registered() && Steady::now() < deadline) std::this_thread::sleep_for(1ms);
    }
  }

  ~Cluster() {
    for (auto& w : workers_) w->stop();
    scheduler_->stop();
  }

  bool ready() const {
    return std::all_of(workers_.begin(), workers_.end(), [](auto& w) { return w->registered(); });
  }

  static JobSpec job(std::uint64_t seq, int ms, std::uint32_t cores = 1) {
    JobSpec spec;
    spec.type = JobType::kSleep;
    spec.params = std::to_string(seq) + ":" + std::to_string(ms);
    spec.resources = {cores, 100};
    return spec;
  }

  // Polls the scheduler's own state (no RPC) until every job has finished.
  // False on timeout or if any job failed.
  bool wait_all_succeeded(const std::vector<JobId>& ids, std::chrono::seconds timeout = 60s) {
    const auto deadline = Steady::now() + timeout;
    for (JobId id : ids) {
      for (;;) {
        const auto status = scheduler_->core().status(id);
        if (status && status->state == JobState::kSucceeded) break;
        if (status && status->state == JobState::kFailed) return false;
        if (Steady::now() > deadline) return false;
        std::this_thread::sleep_for(200us);
      }
    }
    return true;
  }

  const std::string& address() const { return address_; }
  Worker& worker(int i) { return *workers_[i]; }

  Recorder recorder;

 private:
  std::unique_ptr<SchedulerServer> scheduler_;
  std::string address_;
  std::vector<std::unique_ptr<Worker>> workers_;
};

// Submits jobs[i] at start + offsets[i] (or as soon as possible when behind),
// from `threads` client threads. Returns ids and the actual submit times.
struct Submitted {
  std::vector<JobId> ids;
  std::vector<Steady::time_point> at;
};

Submitted submit_all(const std::string& address, const std::vector<JobSpec>& jobs, int threads,
                     Steady::time_point start = {},
                     const std::vector<std::chrono::microseconds>& offsets = {}) {
  Submitted out;
  out.ids.resize(jobs.size());
  out.at.resize(jobs.size());
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&, t] {
      SchedulerClient client(address);
      for (std::size_t i = t; i < jobs.size(); i += threads) {
        if (!offsets.empty()) std::this_thread::sleep_until(start + offsets[i]);
        out.at[i] = Steady::now();
        const SubmitResult r = client.submit(jobs[i]);
        out.ids[i] = r.accepted ? r.job_id : 0;
      }
    });
  }
  for (auto& t : pool) t.join();
  return out;
}

// Milliseconds from submit to arrival at a worker, for each arrival whose
// sequence number falls in [base, base + n). `keep` filters by worker.
std::vector<double> waits(const std::vector<Recorder::Arrival>& arrivals, std::uint64_t base,
                          const Submitted& submitted,
                          const std::function<bool(int)>& keep = nullptr) {
  std::vector<double> out;
  for (const auto& a : arrivals) {
    if (a.seq < base || a.seq >= base + submitted.at.size()) continue;
    if (keep && !keep(a.worker)) continue;
    out.push_back(ms_between(submitted.at[a.seq - base], a.at));
  }
  return out;
}

void report_latency(benchmark::State& state, const std::vector<double>& ms, const char* prefix) {
  state.counters[std::string(prefix) + "p50_ms"] = percentile(ms, 0.50);
  state.counters[std::string(prefix) + "p99_ms"] = percentile(ms, 0.99);
  state.counters[std::string(prefix) + "max_ms"] = percentile(ms, 1.0);
}

// --- Throughput and scaling ------------------------------------------------

// A burst of 2000 zero-length one-core jobs from 4 client threads, on 1-8
// workers of 4 cores. Time until all have succeeded. Since the jobs take no
// time, this measures the scheduler and the RPCs around each job.
void BM_Throughput(benchmark::State& state) {
  ClusterOptions options;
  options.workers = static_cast<int>(state.range(0));
  Cluster cluster(options);
  if (!cluster.ready()) return state.SkipWithError("workers did not register");
  constexpr int kJobs = 2000;
  std::uint64_t base = 0;
  std::vector<double> all_waits;
  for (auto _ : state) {
    std::vector<JobSpec> jobs;
    for (int i = 0; i < kJobs; ++i) jobs.push_back(Cluster::job(base + i, 0));
    const auto start = Steady::now();
    const Submitted submitted = submit_all(cluster.address(), jobs, 4);
    if (!cluster.wait_all_succeeded(submitted.ids)) return state.SkipWithError("jobs did not finish");
    state.SetIterationTime(seconds_between(start, Steady::now()));
    const auto w = waits(cluster.recorder.take(), base, submitted);
    all_waits.insert(all_waits.end(), w.begin(), w.end());
    base += kJobs;
  }
  state.SetItemsProcessed(state.iterations() * kJobs);
  report_latency(state, all_waits, "wait_");
}

// --- Latency ---------------------------------------------------------------

// One job at a time on an idle cluster: the floor on submit-to-assignment.
void BM_IdleAssignLatency(benchmark::State& state) {
  Cluster cluster(ClusterOptions{});
  if (!cluster.ready()) return state.SkipWithError("workers did not register");
  SchedulerClient client(cluster.address());
  std::vector<double> latencies;
  std::uint64_t seq = 0;
  for (auto _ : state) {
    const auto start = Steady::now();
    const SubmitResult r = client.submit(Cluster::job(seq++, 0));
    if (!r.accepted || !cluster.recorder.wait_for_count(1)) {
      return state.SkipWithError("job was not assigned");
    }
    const auto arrival = cluster.recorder.take().front().at;
    state.SetIterationTime(seconds_between(start, arrival));
    latencies.push_back(ms_between(start, arrival));
    cluster.wait_all_succeeded({r.job_id});  // start the next one idle
  }
  report_latency(state, latencies, "");
}

// Jobs arriving at a steady rate for 2 seconds: 5ms one-core jobs on 4 workers
// of 4 cores, which can finish at most about 3200 a second. Above that the
// queue grows and waits climb.
void BM_SteadyRateLatency(benchmark::State& state) {
  Cluster cluster(ClusterOptions{});
  if (!cluster.ready()) return state.SkipWithError("workers did not register");
  const std::int64_t rate = state.range(0);
  const std::int64_t count = rate * 2;
  std::uint64_t base = 0;
  std::vector<double> all_waits;
  for (auto _ : state) {
    std::vector<JobSpec> jobs;
    std::vector<std::chrono::microseconds> offsets;
    for (std::int64_t i = 0; i < count; ++i) {
      jobs.push_back(Cluster::job(base + i, 5));
      offsets.emplace_back(i * 1'000'000 / rate);
    }
    const auto start = Steady::now() + 10ms;
    const Submitted submitted = submit_all(cluster.address(), jobs, 8, start, offsets);
    if (!cluster.wait_all_succeeded(submitted.ids)) return state.SkipWithError("jobs did not finish");
    state.SetIterationTime(seconds_between(start, Steady::now()));
    const auto w = waits(cluster.recorder.take(), base, submitted);
    all_waits.insert(all_waits.end(), w.begin(), w.end());
    base += count;
  }
  state.SetItemsProcessed(state.iterations() * count);
  report_latency(state, all_waits, "wait_");
}

// --- Utilization and makespan ----------------------------------------------

// 160 jobs of 1, 2, 4 or 8 cores, each sleeping 20-200ms, all submitted at
// once to 4 workers of 8 cores. Makespan is the time until the last finishes.
// The lower bound is max(total core-time / total cores, longest job); the gap
// is cores left idle, mostly because a big job can't fit next to small ones.
void BM_Makespan(benchmark::State& state, PlacementPolicy placement) {
  ClusterOptions options;
  options.cores = 8;
  options.placement = placement;
  Cluster cluster(options);
  if (!cluster.ready()) return state.SkipWithError("workers did not register");
  constexpr int kJobs = 160;
  const double total_cores = options.workers * options.cores;

  std::vector<int> cores, ms;
  double core_ms = 0, longest = 0;
  for (int i = 0; i < kJobs; ++i) {
    const std::uint64_t r = random_value(7, i);
    cores.push_back(1 << (r % 4));
    ms.push_back(20 + static_cast<int>((r >> 8) % 181));
    core_ms += cores.back() * ms.back();
    longest = std::max<double>(longest, ms.back());
  }
  const double lower_bound = std::max(core_ms / total_cores, longest);

  std::uint64_t base = 0;
  std::vector<double> makespans;
  for (auto _ : state) {
    std::vector<JobSpec> jobs;
    for (int i = 0; i < kJobs; ++i) {
      jobs.push_back(Cluster::job(base + i, ms[i], static_cast<std::uint32_t>(cores[i])));
    }
    const auto start = Steady::now();
    const Submitted submitted = submit_all(cluster.address(), jobs, 1);
    if (!cluster.wait_all_succeeded(submitted.ids)) return state.SkipWithError("jobs did not finish");
    const auto end = Steady::now();
    state.SetIterationTime(seconds_between(start, end));
    makespans.push_back(ms_between(start, end));
    cluster.recorder.take();
    base += kJobs;
  }
  const double makespan = percentile(makespans, 0.5);
  state.counters["makespan_ms"] = makespan;
  state.counters["lower_bound_ms"] = lower_bound;
  state.counters["utilization_pct"] = 100.0 * core_ms / (total_cores * makespan);
}

// --- Failure recovery ------------------------------------------------------

// Stop the worker running a job, then time until the job reaches another
// worker. The scheduler must first notice the silence (the lease), so this
// should be about lease minus the time since the last heartbeat, plus up to
// one loop interval (50ms). Heartbeats are a fifth of the lease, as in the
// defaults (1s and 5s).
void BM_FailureRecovery(benchmark::State& state) {
  const Duration lease(state.range(0));
  std::vector<double> recoveries;
  std::uint64_t seq = 0;
  for (auto _ : state) {
    ClusterOptions options;
    options.workers = 3;
    options.cores = 2;
    options.lease = lease;
    options.heartbeat = lease / 5;
    options.contact_timeout = lease * 4 / 5;
    Cluster cluster(options);
    if (!cluster.ready()) return state.SkipWithError("workers did not register");

    SchedulerClient client(cluster.address());
    client.submit(Cluster::job(seq++, 600'000));
    if (!cluster.recorder.wait_for_count(1)) return state.SkipWithError("job never ran");
    const int victim = cluster.recorder.take().front().worker;

    const auto killed = Steady::now();
    cluster.worker(victim).stop();
    if (!cluster.recorder.wait_for_count(1)) return state.SkipWithError("job was not moved");
    const auto moved = cluster.recorder.take().front();
    if (moved.worker == victim) return state.SkipWithError("job went back to the dead worker");

    state.SetIterationTime(seconds_between(killed, moved.at));
    recoveries.push_back(ms_between(killed, moved.at));
  }
  state.counters["lease_ms"] = static_cast<double>(lease.count());
  state.counters["min_ms"] = percentile(recoveries, 0);
  state.counters["max_ms"] = percentile(recoveries, 1.0);
}

// --- Known issue: one slow worker delays everyone --------------------------

// The loop sends AssignJob calls one at a time. When worker 0 takes `delay`
// to accept each one, assignments to the other three wait behind it. 400
// zero-length jobs on 4 workers of 4 cores.
void BM_SlowWorker(benchmark::State& state) {
  ClusterOptions options;
  options.slow_first_worker = Duration(state.range(0));
  Cluster cluster(options);
  if (!cluster.ready()) return state.SkipWithError("workers did not register");
  constexpr int kJobs = 400;
  std::uint64_t base = 0;
  std::vector<double> fast_waits;
  for (auto _ : state) {
    std::vector<JobSpec> jobs;
    for (int i = 0; i < kJobs; ++i) jobs.push_back(Cluster::job(base + i, 0));
    const auto start = Steady::now();
    const Submitted submitted = submit_all(cluster.address(), jobs, 4);
    if (!cluster.wait_all_succeeded(submitted.ids)) return state.SkipWithError("jobs did not finish");
    state.SetIterationTime(seconds_between(start, Steady::now()));
    const auto w = waits(cluster.recorder.take(), base, submitted, [](int w) { return w != 0; });
    fast_waits.insert(fast_waits.end(), w.begin(), w.end());
    base += kJobs;
  }
  state.SetItemsProcessed(state.iterations() * kJobs);
  report_latency(state, fast_waits, "fast_workers_wait_");
}

BENCHMARK(BM_Throughput)
    ->ArgName("workers")
    ->Arg(1)->Arg(2)->Arg(4)->Arg(8)
    ->Iterations(3)->UseManualTime()->Unit(benchmark::kMillisecond);
BENCHMARK(BM_IdleAssignLatency)->Iterations(300)->UseManualTime()->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_SteadyRateLatency)
    ->ArgName("jobs_per_s")
    ->Arg(100)->Arg(500)->Arg(1000)->Arg(2000)->Arg(4000)
    ->Iterations(2)->UseManualTime()->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Makespan, least_loaded, PlacementPolicy::kLeastLoaded)
    ->Iterations(3)->UseManualTime()->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Makespan, bin_packing, PlacementPolicy::kBinPacking)
    ->Iterations(3)->UseManualTime()->Unit(benchmark::kMillisecond);
BENCHMARK(BM_FailureRecovery)
    ->ArgName("lease_ms")
    ->Arg(250)->Arg(500)->Arg(1000)->Arg(2000)->Arg(5000)
    ->Iterations(5)->UseManualTime()->Unit(benchmark::kMillisecond);
BENCHMARK(BM_SlowWorker)
    ->ArgName("delay_ms")
    ->Arg(0)->Arg(5)->Arg(20)
    ->Iterations(2)->UseManualTime()->Unit(benchmark::kMillisecond);

}  // namespace
}  // namespace ds

BENCHMARK_MAIN();
