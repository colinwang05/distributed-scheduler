# Distributed Job Scheduler

A C++20 distributed job scheduler inspired by Google's Borg.

**Status:** MVP with real workloads. A scheduler, workers and a client run as separate processes
over gRPC, natively or as a Docker Compose cluster. Workers cancel jobs that pass their time limit, that the scheduler
gave to someone else, or when they lose contact with the scheduler. There are
four built-in job types.

## Layout

| Path | Contents |
|---|---|
| `proto/scheduler.proto` | gRPC interface, compiled into the `ds_proto` library |
| `include/ds/` | Headers. Behaviour is specified in their comments |
| `src/` | Core logic (`ds_core`) and networking (`ds_net`) |
| `apps/` | Scheduler, worker and client entry points |
| `tests/` | GoogleTest suite |
| `benchmarks/` | Google Benchmark suite, results and how to rerun them |
| `Dockerfile`, `compose.yaml` | Image with all three apps; a 1 scheduler, 3 worker cluster |
| `scripts/cluster_test.sh` | Failure tests against the Docker cluster |

## Build and test

Needs CMake, GoogleTest and gRPC:

```bash
brew install cmake googletest grpc pkg-config google-benchmark
```

Use Xcode's toolchain, not older Command Line Tools. Older tools build, but
warn that the Homebrew libraries target a newer macOS:

```bash
sudo xcode-select -s /Applications/Xcode.app/Contents/Developer
```

The generated code lands in `build/generated/` and is included as
`"scheduler.pb.h"` and `"scheduler.grpc.pb.h"`.

```bash
cmake -S . -B build && cmake --build build -j && ctest --test-dir build --output-on-failure
```

## Run a cluster

Each command in its own terminal, from the project root:

```bash
./build/ds_scheduler --port=5000
```

```bash
./build/ds_worker --id=a --cores=4 --memory=8000
```

```bash
./build/ds_worker --id=b --cores=4 --memory=8000
```

```bash
./build/ds_client submit --type=sleep --params=2000 --cores=2 --wait
```

Stop the worker running the job with Ctrl+C, and after the 5s lease the job
finishes on the other worker. `ds_client` with no arguments prints its options.

| Scheduler flag | Default |
|---|---|
| `--port` | 5000 |
| `--queue` | `fifo` or `priority` |
| `--placement` | `least-loaded` or `bin-packing` |
| `--lease-ms`, `--starvation-ms`, `--max-worker-losses`, `--loop-ms` | 5000, 30000, 3, 50 |

| Worker flag | Default |
|---|---|
| `--id` | required |
| `--cores`, `--memory` | all CPU cores, 8000 |
| `--scheduler` | `127.0.0.1:5000` |
| `--port`, `--advertise-host` | any free port, `127.0.0.1` |
| `--heartbeat-ms` | 1000 |

## Run a cluster in Docker

`compose.yaml` runs one scheduler and three workers (2 cores, 2000 MB each),
each in its own container, built from one Ubuntu 24.04 image:

```bash
docker compose up --build -d
```

```bash
docker compose exec scheduler ds_client submit --type=sort --params=n=1000000 --cores=2 --wait
```

The scheduler is also published on the host at port 5050 (5000 is usually
taken by macOS's AirPlay Receiver; set `DS_PORT` to change it):

```bash
./build/ds_client submit --scheduler=127.0.0.1:5050 --type=sleep --params=2000 --wait
```

Make failures by hand:

| Command | Simulates | Expected |
|---|---|---|
| `docker compose kill worker-2` | A crash | After the 5s lease its jobs move to another worker, counting one worker loss |
| `docker compose pause worker-2`, later `unpause` | A frozen machine or a network partition | As a crash; on waking, the worker is told it is unknown, cancels its jobs (or has its late results refused as stale) and registers again |
| `docker compose restart scheduler` | Scheduler restart | Workers register again; earlier jobs are gone, since state is in memory |
| `docker compose start worker-2` | A replacement machine | It registers and takes new jobs |

`scripts/cluster_test.sh` runs all of these and checks the outcomes, then takes
the cluster down. It takes about a minute.

```bash
scripts/cluster_test.sh
```

Each worker is its own service rather than a replica of one, since it needs a
name only it answers to (`--advertise-host`). To add one, copy a worker block
in `compose.yaml`. `docker build --target test .` runs the test suite on Linux.

## Job types

| `--type` | `--params` | Result |
|---|---|---|
| `sleep` | milliseconds, e.g. `500` | how long it slept |
| `matrix-multiply` | `n=512,seed=7`, `n` up to 2048 | checksum of the product |
| `sort` | `n=1000000,seed=7`, `n` up to 10000000 | checksum of the sorted numbers, order verified |
| `monte-carlo` | `samples=1000000,seed=7`, up to 1000000000 | estimate of pi |

`seed` is optional and defaults to 0. A result depends only on the params, not
on the number of cores or the worker, so a rerun gives the same answer.

## Testing a concurrent system

Thread interleaving is not deterministic, so the suite is split by what each
layer can promise.

| ctest label | Determinism | What it checks |
|---|---|---|
| `unit` | Full | Exact decisions, using a manual clock and fixed tie-breaks |
| `simulation` | Full, per seed | Invariants after every step of random event sequences |
| `concurrency` | Interleaving varies | Only properties true under every interleaving |
| `e2e` | Real time and network | A real scheduler and workers in one process, over localhost; and a real worker against a fake scheduler |

Run one layer with `ctest --test-dir build -L unit`.

A concurrency test that passes once proves little. Repeat it, and run it under
ThreadSanitizer:

```bash
ctest --test-dir build -L concurrency --repeat until-fail:100
```

```bash
cmake -S . -B build-tsan -DDS_SANITIZER=thread && cmake --build build-tsan -j && ctest --test-dir build-tsan --output-on-failure
```

Even then, passing tests do not prove the absence of races.

## Implementation order

1. ~~Core: `job_queue.cc`, `placement.cc`, `scheduler_core.cc`, `thread_pool.cc`~~
2. ~~MVP: gRPC wiring and the three apps, with end-to-end tests~~
3. ~~Worker failure handling: cancellation, contact loss, chunk errors~~
4. ~~Real workloads: matrix multiply, sort, Monte Carlo~~
5. ~~Work stealing, with thread pool benchmarks (see `benchmarks/README.md`)~~
6. ~~Docker Compose cluster, with failure tests by killing containers~~
7. Cluster benchmarks
