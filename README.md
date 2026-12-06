# Distributed Job Scheduler

A small distributed job scheduler in C++20, loosely inspired by Google's Borg.

I didn't want to rebuild Borg or Kubernetes. The goal was something small enough
to understand end to end, but real enough that the hard parts show up:
concurrency, deciding what "done" means when machines fail, and proving any of
it works with tests and benchmarks instead of hoping.

Right now there's a scheduler, any number of workers and a command-line client,
all separate processes talking over gRPC. You can run them natively or as a
Docker Compose cluster, and then kill containers to watch it recover.

## How it works

There are three kinds of process:

| Process | Job |
|---|---|
| `ds_client` | Submits jobs and checks on them |
| `ds_scheduler` | Queues jobs, tracks what each worker has free, decides where things run, notices when workers die |
| `ds_worker` | Registers with the scheduler, heartbeats every second, runs jobs on a thread pool, reports back |

A job's life looks like this:

1. A worker registers, then sends a heartbeat about once a second.
2. The client submits a job and gets back an id.
3. The scheduler's loop finds a worker with enough CPU and memory, reserves it,
   and sends the job over.
4. The worker says it has started, runs the job, and reports the result.
5. The client polls until the job has `SUCCEEDED` or `FAILED`.

All the scheduling decisions live in one class, `SchedulerCore`, which has no
networking or threads of its own. That made it possible to test the logic with
a fake clock, without spinning up servers.

### What happens when things break

The one thing I wanted to get right: **each job ends up with exactly one
accepted result**. That's different from running exactly once. A job might
run twice (say a worker goes quiet, the job gets moved, then the old worker
wakes up and finishes it anyway), but only one result counts. So jobs have to
be safe to rerun.

| What goes wrong | What the scheduler does |
|---|---|
| The job itself fails | Retries it, up to the job's `max_retries` |
| The job runs past its time limit | The worker cancels it and reports a failure, which counts as a retry |
| A worker goes silent for 5s | Moves its jobs elsewhere. If a job loses 3 workers this way, it's marked failed, on the theory that it's probably what's killing them |
| A worker comes back after being written off | It's told it's unknown, cancels what it was doing, and registers again. Anything it reports late is ignored |
| Sending a job to a worker fails | Puts the job back in the queue, without using up a retry |

Workers also look after themselves: if a worker can't reach the scheduler for
4 seconds, it assumes its jobs have been given to someone else and stops them.

### Scheduling

- Jobs go in FIFO order, or by priority (higher first, oldest first among
  equals).
- Placement is either least-loaded (spread jobs out) or bin-packing (fill one
  machine before using the next).
- If a job doesn't fit anywhere right now, it's skipped and the next one gets a
  chance. After 30 seconds of waiting, it blocks the queue so it can't starve
  forever.
- A job too big for every worker is rejected up front.
- Resource limits are just bookkeeping. Nothing stops a job from using more
  than it asked for.

## Building it

You'll need CMake, gRPC and GoogleTest (Google Benchmark is optional). On a Mac:

```bash
brew install cmake googletest grpc pkg-config google-benchmark
```

Use Xcode's toolchain rather than an old Command Line Tools install. The older
one still works, but prints a wall of linker warnings because the Homebrew
libraries target a newer macOS:

```bash
sudo xcode-select -s /Applications/Xcode.app/Contents/Developer
```

Then build and run the tests:

```bash
cmake -S . -B build && cmake --build build -j && ctest --test-dir build --output-on-failure
```

The gRPC code is generated into `build/generated/`.

## Running a cluster locally

Open a few terminals in the project root. Start the scheduler:

```bash
./build/ds_scheduler --port=5000
```

Then two workers:

```bash
./build/ds_worker --id=a --cores=4 --memory=8000
```

```bash
./build/ds_worker --id=b --cores=4 --memory=8000
```

And submit something:

```bash
./build/ds_client submit --type=sleep --params=2000 --cores=2 --wait
```

A fun thing to try: hit Ctrl+C on whichever worker picked up the job. About 5
seconds later the scheduler gives up on it and the job finishes on the other
one. Run `ds_client` with no arguments to see all its options.

Scheduler flags:

| Flag | Default |
|---|---|
| `--port` | 5000 |
| `--queue` | `fifo` (or `priority`) |
| `--placement` | `least-loaded` (or `bin-packing`) |
| `--lease-ms`, `--starvation-ms`, `--max-worker-losses`, `--loop-ms` | 5000, 30000, 3, 50 |

Worker flags:

| Flag | Default |
|---|---|
| `--id` | required |
| `--cores`, `--memory` | every CPU core, 8000 MB |
| `--scheduler` | `127.0.0.1:5000` |
| `--port`, `--advertise-host` | any free port, `127.0.0.1` |
| `--heartbeat-ms` | 1000 |

## Running it in Docker

Running everything on one laptop is fine for poking around, but it doesn't
feel like a real cluster. `compose.yaml` gives you one scheduler and three
workers (2 cores and 2000 MB each), each in its own container:

```bash
docker compose up --build -d
```

```bash
docker compose exec scheduler ds_client submit --type=sort --params=n=1000000 --cores=2 --wait
```

The scheduler is also exposed on the host at port 5050, so a native client
works too. I didn't use 5000 because macOS's AirPlay Receiver sits on it. Set
`DS_PORT` if 5050 is taken as well.

```bash
./build/ds_client submit --scheduler=127.0.0.1:5050 --type=sleep --params=2000 --wait
```

This is where it gets fun, since you can break things on purpose:

| Try this | It's like | What you should see |
|---|---|---|
| `docker compose kill worker-2` | A machine crashing | After 5 seconds its jobs move to another worker |
| `docker compose pause worker-2`, then `unpause` | A machine freezing, or a network partition | Same as a crash. When it wakes up it's told it was forgotten, drops its stale work and registers again |
| `docker compose restart scheduler` | The scheduler restarting | Workers re-register with the new one. Old jobs are gone, since state only lives in memory |
| `docker compose start worker-2` | Adding a replacement machine | It registers and starts taking jobs |

`scripts/cluster_test.sh` does all of the above automatically and checks the
results. It takes about a minute and tears the cluster down afterwards.

```bash
scripts/cluster_test.sh
```

One thing that tripped me up: each worker has to tell the scheduler an address
that reaches *it*, not just any worker. That's why the workers are three
separate services rather than three replicas of one. To add another, copy a
worker block in `compose.yaml`.

You can also run the whole test suite on Linux with
`docker build --target test .`.

## Job types

Jobs are built-in task types, not arbitrary binaries:

| `--type` | `--params` | What you get back |
|---|---|---|
| `sleep` | milliseconds, e.g. `500` | how long it slept |
| `matrix-multiply` | `n=512,seed=7` (n up to 2048) | a checksum of the product |
| `sort` | `n=1000000,seed=7` (n up to 10 million) | a checksum of the sorted numbers, after checking the order |
| `monte-carlo` | `samples=1000000,seed=7` (up to 1 billion) | an estimate of pi |

`seed` is optional and defaults to 0.

Results depend only on the params. The core count, the worker and even the
compiler don't matter: the Monte Carlo estimate is the same from clang on macOS
as from GCC on Linux. That matters more than it sounds. If a job gets retried
on a different machine, you want to get the same answer back.

## Testing

Testing concurrent code is awkward because thread timing changes on every run.
I ended up splitting the tests by how much each kind can actually promise:

| ctest label | How deterministic | What it checks |
|---|---|---|
| `unit` | Fully | Exact scheduling decisions, using a fake clock and fixed tie-breaks |
| `simulation` | Fully, given the seed | Invariants after every step of random event sequences |
| `concurrency` | Not at all | Only things that hold no matter how threads interleave |
| `e2e` | Real network, real time | A real scheduler and workers over localhost, plus a real worker against a fake scheduler |

Run one group with `ctest --test-dir build -L unit`.

A concurrency test passing once doesn't tell you much, so I run them a few
hundred times in a row and under ThreadSanitizer:

```bash
ctest --test-dir build -L concurrency --repeat until-fail:100
```

```bash
cmake -S . -B build-tsan -DDS_SANITIZER=thread && cmake --build build-tsan -j && ctest --test-dir build-tsan --output-on-failure
```

Even that doesn't prove there are no races. It just makes them a lot less
likely to be hiding.

## Benchmarks

There are three Google Benchmark suites: the scheduler core on its own, a real
cluster over localhost gRPC, and the worker's thread pool. Full tables and
how to rerun them are in [`benchmarks/README.md`](benchmarks/README.md). The
highlights, on an M2 Max:

| What | Result |
|---|---|
| Throughput, zero-length jobs | About 6,200 jobs a second on 8 workers, growing with the cluster |
| Submit to assignment, idle cluster | 0.13 ms p50, 0.16 ms p99 |
| Submit to assignment, steady load under capacity | p99 under 2 ms |
| Core utilization, mixed job sizes | About 92%, within 8% of the best possible |
| Recovery from a dead worker | The lease (5s by default) plus at most 50ms |
| Scheduler core alone | About 1M job lifecycles a second on one thread, 300k under contention |

The most useful thing the benchmarks did was find a weakness. The scheduler
used to send assignments to workers one at a time from its main loop, so a
single worker that was 5ms slow to answer cut the whole cluster's throughput
by 8x, and throughput stopped at about 4,500 jobs a second however many
workers there were. Now each worker gets its own sender thread. A slow worker
no longer delays anyone else (healthy workers' p99 went from 735ms to 33ms in
that test), and throughput scales with the cluster again.

I first tried gRPC's async API, which needs no extra threads, but
ThreadSanitizer can't see inside the gRPC library and flagged every call as a
race. I'd rather keep TSan useful than suppress it, so it's a thread per
worker.

The worker's thread pool started as a single shared queue. I later switched it
to work stealing (one queue per thread, idle threads take from busy ones) and
benchmarked both:

- With lots of tiny tasks spawned from inside the pool, work stealing is 2-9x
  faster. The shared queue actually got *slower* with more threads, since every
  thread fought over the same lock.
- For the real jobs this project runs, it makes no difference. They're coarse
  enough that queueing overhead doesn't matter.
- Waking an idle pool got a bit slower (about 3µs to 5.8µs). I know why, and
  it's on the list.

## Known limitations

- Scheduler state is in memory, so restarting the scheduler loses every job.
- Cancellation is cooperative. A job that never checks its cancel flag can't be
  stopped.
- There's no delay between retries, and no history of why earlier attempts
  failed.
- Finished jobs are never cleaned up, so the scheduler's memory grows over
  time.
- The scheduler keeps one sender thread for every worker that ever
  registered, even dead ones. Fine for tens of workers, wasteful for
  thousands.
- Every scheduling pass retries every waiting job, so a long queue makes each
  pass slower (about 1ms with 10,000 jobs waiting).

## Layout

| Path | What's in it |
|---|---|
| `proto/scheduler.proto` | The gRPC interface |
| `include/ds/` | Headers. The comments spell out how each piece should behave |
| `src/` | Core logic (`ds_core`, no networking) and networking (`ds_net`) |
| `apps/` | Entry points for the three programs, mostly just flag parsing |
| `tests/` | GoogleTest suite |
| `benchmarks/` | Google Benchmark suites (pool, core, cluster) and results |
| `Dockerfile`, `compose.yaml` | The Docker image and the 3-worker cluster |
| `scripts/cluster_test.sh` | Failure tests against the Docker cluster |

## Progress

- [x] Core: job queue, placement, scheduler logic, thread pool
- [x] MVP: gRPC wiring, the three programs, end-to-end tests
- [x] Worker failure handling: cancellation, lost contact, crashing jobs
- [x] Real workloads: matrix multiply, sort, Monte Carlo
- [x] Work-stealing thread pool, with benchmarks
- [x] Docker Compose cluster, with failure tests
- [x] Benchmarks: throughput, latency, utilization, recovery time, lock
      contention, scaling
- [x] Send assignments concurrently, so one slow worker can't stall the rest
- [ ] Maybe: persist scheduler state in a Raft-backed store so it survives
      restarts
