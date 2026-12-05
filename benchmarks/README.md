# Benchmarks

Google Benchmark suite (`brew install google-benchmark`). Build in Release:

```bash
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF && cmake --build build-bench -j --target pool_benchmark
```

## Thread pool: shared queue against work stealing

`pool_benchmark` runs the same cases on either pool, chosen by `DS_POOL`:

```bash
DS_POOL=shared ./build-bench/benchmarks/pool_benchmark --benchmark_repetitions=5 --benchmark_report_aggregates_only=true --benchmark_out=shared.json --benchmark_out_format=json
```

```bash
DS_POOL=stealing ./build-bench/benchmarks/pool_benchmark --benchmark_repetitions=5 --benchmark_report_aggregates_only=true --benchmark_out=stealing.json --benchmark_out_format=json
```

```bash
python3 benchmarks/compare.py shared.json stealing.json
```

| Case | What it models |
|---|---|
| `ForkJoinTree` | Divide and conquer: each task spawns two more, 131,071 tasks of ~50ns, all submitted from pool threads |
| `TinyTasksFromPoolThreads` | Each pool thread submits 20,000 tasks of ~50ns |
| `TinyTasksFromOutside` | 4 outside threads submit 80,000 tasks of ~50ns |
| `OneSpawnerMediumTasks` | One pool thread submits 4,000 tasks of ~10us; the others must steal them |
| `MediumTasksFromOutside` | One outside thread submits 4,000 tasks of ~10us |
| `IdleWakeLatency` | One task at a time on an idle pool: submit to finish |
| `RealJobs*` | The worker's real use: eight 2-core jobs at once via `run_chunks` on 8 threads |

### Results

Apple M2 Max (8 performance and 4 efficiency cores), 2026-12-04. Medians of 5
repetitions, wall time. Raw JSON is in `results/`. Run-to-run variation is up
to about 10%, so differences smaller than that are noise.

`pool-v1-baseline.json` is the shared-queue pool built from the commit before
work stealing; it matches `pool-shared.json` within noise, so keeping version 1
selectable did not change it.

| Benchmark | shared | stealing | Speedup |
|---|---:|---:|---:|
| ForkJoinTree/threads:1 | 13.7 ms | 13.2 ms | 1.04x |
| ForkJoinTree/threads:2 | 25.9 ms | 9.47 ms | 2.73x |
| ForkJoinTree/threads:4 | 31.7 ms | 8.58 ms | 3.69x |
| ForkJoinTree/threads:8 | 68.4 ms | 7.95 ms | **8.60x** |
| ForkJoinTree/threads:12 | 58.5 ms | 9.67 ms | 6.05x |
| TinyTasksFromPoolThreads/threads:1 | 1.59 ms | 1.63 ms | 0.97x |
| TinyTasksFromPoolThreads/threads:2 | 5.02 ms | 2.63 ms | 1.91x |
| TinyTasksFromPoolThreads/threads:4 | 13.6 ms | 4.56 ms | 2.98x |
| TinyTasksFromPoolThreads/threads:8 | 34 ms | 12.3 ms | 2.76x |
| TinyTasksFromPoolThreads/threads:12 | 48.1 ms | 17.9 ms | 2.69x |
| TinyTasksFromOutside/threads:1 | 11.5 ms | 10 ms | 1.15x |
| TinyTasksFromOutside/threads:2 | 14 ms | 11.2 ms | 1.25x |
| TinyTasksFromOutside/threads:4 | 16.9 ms | 13.3 ms | 1.27x |
| TinyTasksFromOutside/threads:8 | 16.4 ms | 16.7 ms | 0.98x |
| TinyTasksFromOutside/threads:12 | 20.8 ms | 18.5 ms | 1.12x |
| OneSpawnerMediumTasks/threads:1 | 77.6 ms | 78.1 ms | 0.99x |
| OneSpawnerMediumTasks/threads:2 | 39.1 ms | 39 ms | 1.00x |
| OneSpawnerMediumTasks/threads:4 | 20 ms | 19.9 ms | 1.01x |
| OneSpawnerMediumTasks/threads:8 | 10.6 ms | 10.6 ms | 1.00x |
| OneSpawnerMediumTasks/threads:12 | 9.49 ms | 9.73 ms | 0.98x |
| MediumTasksFromOutside/threads:1 | 77.2 ms | 76.7 ms | 1.01x |
| MediumTasksFromOutside/threads:2 | 39 ms | 38.6 ms | 1.01x |
| MediumTasksFromOutside/threads:4 | 20.3 ms | 19.8 ms | 1.03x |
| MediumTasksFromOutside/threads:8 | 10.6 ms | 10.7 ms | 0.99x |
| MediumTasksFromOutside/threads:12 | 9.19 ms | 9.55 ms | 0.96x |
| IdleWakeLatency/threads:1 | 3.27 us | 3.61 us | 0.91x |
| IdleWakeLatency/threads:8 | 3.04 us | 5.75 us | **0.53x** |
| RealJobsMatrixMultiply | 2.28 ms | 2.19 ms | 1.04x |
| RealJobsSort | 40.8 ms | 41.5 ms | 0.98x |
| RealJobsMonteCarlo | 21 ms | 21.2 ms | 0.99x |
| RealJobsSleep | 12.5 ms | 13 ms | 0.96x |

### What the numbers say

- **Many tiny tasks, submitted from pool threads: 2-9x faster.** The shared
  queue gets *slower* as threads are added (fork-join: 13.7ms on 1 thread,
  68ms on 8) because every push and pop fights over one mutex. With a queue
  per thread, most pushes and pops touch only the thread's own queue.
- **It still stops scaling past about 4 threads.** Every task in these cases
  also decrements one shared atomic (the benchmark's completion latch) and
  allocates a `std::function`, and threads 9-12 are efficiency cores.
- **Tiny tasks from outside threads: about the same.** Outside submissions are
  spread over the queues, but the tasks are then mostly stolen, so the locking
  saved is small.
- **Medium tasks (~10us), and every real job: no difference.** The work dwarfs
  the queueing cost. `run_chunks` submits only one task per reserved core, and
  each claims chunks from an atomic counter, so the worker already balances
  load without the pool's help.
- **Waking an idle pool: about 2.7us slower with 8 threads.** A submit wakes a
  sleeping thread even when another thread is still briefly spinning and would
  have taken the task. That costs a few microseconds per job, against jobs that
  take milliseconds.

So work stealing removes a real scaling collapse, but the scheduler's current
workloads are coarse enough that they don't see it. It would matter if jobs
were split into many more, smaller chunks, or if chunks submitted subtasks.
