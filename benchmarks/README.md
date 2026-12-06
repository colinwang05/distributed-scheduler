# Benchmarks

Google Benchmark suite (`brew install google-benchmark`). Build in Release:

```bash
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF && cmake --build build-bench -j
```

There are three binaries:

| Binary | What it measures |
|---|---|
| `pool_benchmark` | The worker's thread pool: shared queue vs work stealing |
| `core_benchmark` | `SchedulerCore` alone, no network: cost of a scheduling pass, lock contention |
| `cluster_benchmark` | A real scheduler and workers over gRPC on localhost: throughput, latency, utilization, recovery |

All results below are from an Apple M2 Max (8 performance and 4 efficiency
cores). Raw JSON is in `results/`.

## Scheduler core

```bash
./build-bench/benchmarks/core_benchmark --benchmark_repetitions=3 --benchmark_report_aggregates_only=true
```

Medians of 3 repetitions.

**One pass placing every queued job** (1-core jobs, all of which fit):

| Workers | Jobs | Least-loaded | Bin-packing |
|---:|---:|---:|---:|
| 10 | 1,000 | 0.27 ms | 0.22 ms |
| 100 | 1,000 | 1.07 ms | 0.72 ms |
| 1,000 | 1,000 | 7.14 ms | 5.53 ms |
| 10 | 10,000 | 3.02 ms | 2.53 ms |
| 100 | 10,000 | 11.0 ms | 7.35 ms |
| 1,000 | 10,000 | 72.4 ms | 47.5 ms |

Cost grows with jobs × workers: every placement scans every worker, then
updates the copy of the worker list. At 1,000 workers that's about 7µs a job.
Fine for this project's scale, but an index of workers by free space would be
the fix if it ever mattered.

**A pass that places nothing** (100 full workers, jobs waiting):

| Jobs queued | Time per pass |
|---:|---:|
| 10 | 1.8 µs |
| 100 | 11 µs |
| 1,000 | 114 µs |
| 10,000 | 1.1 ms |

The loop runs a pass after every submit and every completion, and each one
retries every queued job, about 0.1µs per job per pass. With 10,000 jobs
waiting, a burst of 1,000 completions a second would spend over a second of
CPU per second just on passes that place nothing.

**Lock contention:** threads running whole job lifecycles (submit, schedule,
mark running, complete, status) on one shared core:

| Threads | Lifecycles per second, all threads |
|---:|---:|
| 1 | 1.02M |
| 2 | 563k |
| 4 | 324k |
| 8 | 361k |

One mutex guards everything, and with more than one thread the total drops by
about 3x: threads spend their time handing the lock back and forth. Even so,
300k lifecycles a second is about 50 times what the cluster below manages, so
the lock is not what limits the cluster today.

## Cluster

```bash
./build-bench/benchmarks/cluster_benchmark
```

A real scheduler and real workers in one process, talking gRPC over
localhost. Production settings (50ms loop, 1s heartbeats, 5s lease) unless
noted. Jobs are `sleep` jobs. A hook in each worker records when each
assignment arrives, so "wait" below means submit to arrival at the worker.

The scheduler used to send `AssignJob` calls from its loop thread, one at a
time. These benchmarks found that to be the main bottleneck, so now each
worker has its own sender thread. Tables show both: "serial" is the first
version (raw results in `results/cluster-serial-send.json`), "per worker" is
the current one (`results/cluster.json`). Makespan and recovery were only run
on the serial version; neither depends on how assignments are sent.

**Throughput and scaling:** 2,000 zero-length jobs submitted at once from 4
client threads, to workers of 4 cores:

| Workers | Serial: jobs/s | Wait p50 | Wait p99 | Per worker: jobs/s | Wait p50 | Wait p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3,460 | 254 ms | 471 ms | 3,560 | 256 ms | 427 ms |
| 2 | 4,660 | 172 ms | 322 ms | 4,660 | 175 ms | 265 ms |
| 4 | 4,580 | 156 ms | 258 ms | 5,720 | 105 ms | 142 ms |
| 8 | 4,380 | 172 ms | 271 ms | 6,250 | 0.66 ms | 1.1 ms |

With serial sending, throughput stopped at about 4,500 jobs a second however
many workers there were: about 220µs per job, roughly one localhost gRPC
round trip, all on one thread. With a sender per worker it now grows with the
cluster, and at 8 workers the sends keep up with the burst, so jobs barely
queue at all. One worker is unchanged, as expected: it still gets one sender.
(The per-worker 1-worker figure is from a rerun. The first run gave 2,250,
and two reruns gave 3,557 and 3,580.)

**Latency on an idle cluster:** one job at a time, 300 times:

| Sending | p50 | p99 | Max |
|---|---:|---:|---:|
| Serial | 0.12 ms | 0.19 ms | 0.76 ms |
| Per worker | 0.13 ms | 0.16 ms | 0.80 ms |

The hop to a sender thread costs nothing measurable here.

A submit wakes the loop straight away, so a job never waits for the 50ms
loop interval.

**Latency under steady load:** 5ms one-core jobs arriving at a fixed rate for
2 seconds, on 4 workers of 4 cores (at most about 3,200 jobs a second if
every core were busy all the time):

| Offered | Serial: achieved | p50 | p99 | Per worker: achieved | p50 | p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 100/s | 100/s | 0.51 ms | 1.4 ms | 100/s | 0.56 ms | 1.8 ms |
| 500/s | 498/s | 0.44 ms | 1.8 ms | 498/s | 0.55 ms | 1.2 ms |
| 1,000/s | 997/s | 0.30 ms | 0.76 ms | 996/s | 0.32 ms | 0.67 ms |
| 2,000/s | 1,993/s | 0.18 ms | 2.0 ms | 1,993/s | 0.18 ms | 0.39 ms |
| 4,000/s | 2,495/s | 598 ms | 1,189 ms | 2,523/s | 580 ms | 1,154 ms |

Below capacity, p99 stays under 2ms either way. Past it, the queue grows and waits jump
to a second. It tops out at about 2,500 jobs a second, below the 3,200 the
cores could do, since a job holds its core while it is being assigned and
reported, not only while it runs.

**Utilization and makespan:** 160 jobs of 1, 2, 4 or 8 cores lasting 20-200ms,
submitted at once to 4 workers of 8 cores. The lower bound is
max(total core-time / cores, longest job):

| Placement | Makespan | Lower bound | Utilization |
|---|---:|---:|---:|
| Least-loaded | 2,093 ms | 1,929 ms | 92.2% |
| Bin-packing | 2,078 ms | 1,929 ms | 92.8% |

Both finish within 8% of the best possible. The difference between them is
within noise for this mix. I expected bin-packing to win clearly, since
spreading small jobs out leaves no room for 8-core ones, but with jobs this
short the space frees up again quickly.

**Recovery from a dead worker:** stop the worker running a job and time until
the job reaches another worker. Heartbeats every lease / 5, as in the
defaults:

| Lease | Recovery, min | Recovery, max |
|---:|---:|---:|
| 250 ms | 266 ms | 268 ms |
| 500 ms | 531 ms | 541 ms |
| 1 s | 1,003 ms | 1,025 ms |
| 2 s | 2,022 ms | 2,053 ms |
| 5 s | 5,001 ms | 5,046 ms |

Recovery is the lease plus at most one loop interval (50ms). Each run starts a
fresh cluster and kills the worker right after it registered, which counts as
a heartbeat, so these are the worst case. A worker dying later in its
heartbeat interval is noticed up to one heartbeat sooner. The lease is the one
knob: shorter means faster recovery, but more false alarms on a slow network.

**One slow worker delays everyone:** 400 zero-length jobs on 4 workers, where
worker 0 takes extra time to accept each assignment. Waits are for jobs on the
other three, healthy workers:

| Worker 0 delay | Serial: jobs/s | Healthy p50 | Healthy p99 | Per worker: jobs/s | Healthy p50 | Healthy p99 |
|---:|---:|---:|---:|---:|---:|---:|
| none | 4,290 | 37 ms | 58 ms | 6,070 | 18 ms | 25 ms |
| 5 ms | 526 | 363 ms | 735 ms | 4,400 | 23 ms | 33 ms |
| 20 ms | 146 | 1,356 ms | 2,720 ms | 2,650 | 24 ms | 35 ms |

With serial sending, a worker 5ms slow to answer cut the whole cluster's
throughput by 8x: the loop waited for each reply before sending the next, so
the healthy workers sat idle. Now the healthy workers' waits don't change
with the delay at all. Total throughput still drops, but only because worker
0's quarter of the jobs is slow to start.

I tried gRPC's async callback API first, since it needs no extra threads. It
worked, but ThreadSanitizer reported every call as a race: the hand-off
happens inside the gRPC library, which isn't instrumented. Suppressing that
would also hide real races in our callbacks, so I went with a blocking call
on a thread per worker instead, which TSan can follow.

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

Medians of 5 repetitions, wall time. Run-to-run variation is up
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
