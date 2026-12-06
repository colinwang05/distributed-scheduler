// SchedulerCore on its own: no network, no loop thread. How much a scheduling
// pass costs, and how far one mutex goes when many threads share the core.
//
// Build in Release; Debug timings are meaningless.
#include <benchmark/benchmark.h>

#include <cstdint>
#include <memory>
#include <string>

#include "ds/clock.h"
#include "ds/scheduler_core.h"

namespace ds {
namespace {

JobSpec one_core_job() {
  JobSpec spec;
  spec.params = "0";
  spec.resources = {1, 100};
  return spec;
}

std::string worker_name(std::int64_t i) {
  std::string name = std::to_string(i);
  return "w" + std::string(6 - name.size(), '0') + name;  // sorts numerically
}

SchedulerConfig config(PlacementPolicy placement) {
  SchedulerConfig c;
  c.placement = placement;
  return c;
}

// One schedule() pass placing every queued job. Each worker has room for twice
// its share, so every job fits under either policy.
void place_all(benchmark::State& state, PlacementPolicy placement) {
  const std::int64_t workers = state.range(0);
  const std::int64_t jobs = state.range(1);
  const auto per_worker = static_cast<std::uint32_t>(std::max<std::int64_t>(1, 2 * jobs / workers));
  ManualClock clock;
  for (auto _ : state) {
    state.PauseTiming();
    auto core = std::make_unique<SchedulerCore>(config(placement), clock);
    for (std::int64_t w = 0; w < workers; ++w) {
      core->register_worker(worker_name(w), {per_worker, per_worker * 100ull});
    }
    for (std::int64_t j = 0; j < jobs; ++j) core->submit(one_core_job());
    state.ResumeTiming();

    const auto placed = core->schedule();

    state.PauseTiming();
    if (static_cast<std::int64_t>(placed.size()) != jobs) state.SkipWithError("not all placed");
    core.reset();  // destroying it is not part of the pass
    state.ResumeTiming();
  }
  state.SetItemsProcessed(state.iterations() * jobs);
}

void BM_PlaceAllLeastLoaded(benchmark::State& state) {
  place_all(state, PlacementPolicy::kLeastLoaded);
}
void BM_PlaceAllBinPacking(benchmark::State& state) {
  place_all(state, PlacementPolicy::kBinPacking);
}

// A pass over a full cluster: nothing fits, so nothing is placed, but every
// queued job is still tried against every worker. The loop runs one of these
// after every submit and every completion.
void BM_IdlePass(benchmark::State& state) {
  constexpr int kWorkers = 100;
  const std::int64_t queued = state.range(0);
  ManualClock clock;  // never advances, so no job ever counts as starving
  SchedulerCore core(config(PlacementPolicy::kLeastLoaded), clock);
  for (int w = 0; w < kWorkers; ++w) core.register_worker(worker_name(w), {4, 400});
  for (int j = 0; j < kWorkers * 4; ++j) core.submit(one_core_job());
  if (core.schedule().size() != kWorkers * 4u) state.SkipWithError("could not fill the cluster");
  for (std::int64_t j = 0; j < queued; ++j) core.submit(one_core_job());

  for (auto _ : state) {
    const auto placed = core.schedule();
    if (!placed.empty()) state.SkipWithError("placed a job on a full cluster");
  }
  state.counters["queued"] = static_cast<double>(queued);
}

// Lock contention: every thread runs whole job lifecycles (submit, schedule,
// mark_running, complete, status) on one shared core, as the gRPC handler
// threads and the loop do. One mutex guards all of it.
SystemClock g_clock;
std::unique_ptr<SchedulerCore> g_core;

void BM_JobLifecycle(benchmark::State& state) {
  if (state.thread_index() == 0) {
    // Other threads wait at the start of the loop until this is done.
    g_core = std::make_unique<SchedulerCore>(config(PlacementPolicy::kLeastLoaded), g_clock);
    for (int w = 0; w < 16; ++w) g_core->register_worker(worker_name(w), {1 << 20, 1ull << 40});
  }
  for (auto _ : state) {
    const SubmitResult submitted = g_core->submit(one_core_job());
    // This thread may place, and so finish, jobs other threads submitted.
    for (const Assignment& a : g_core->schedule()) {
      g_core->mark_running(a.job_id, a.attempt_id);
      g_core->complete(a.job_id, a.attempt_id, true, "");
    }
    benchmark::DoNotOptimize(g_core->status(submitted.job_id));
  }
  state.SetItemsProcessed(state.iterations());
}

BENCHMARK(BM_PlaceAllLeastLoaded)
    ->ArgNames({"workers", "jobs"})
    ->ArgsProduct({{10, 100, 1000}, {1000, 10000}})
    ->Unit(benchmark::kMillisecond);
BENCHMARK(BM_PlaceAllBinPacking)
    ->ArgNames({"workers", "jobs"})
    ->ArgsProduct({{10, 100, 1000}, {1000, 10000}})
    ->Unit(benchmark::kMillisecond);
BENCHMARK(BM_IdlePass)->ArgName("queued")->Arg(10)->Arg(100)->Arg(1000)->Arg(10000)->Unit(
    benchmark::kMicrosecond);
BENCHMARK(BM_JobLifecycle)->ThreadRange(1, 8)->UseRealTime()->Unit(benchmark::kMicrosecond);

}  // namespace
}  // namespace ds

BENCHMARK_MAIN();
