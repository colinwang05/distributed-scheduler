# Distributed Job Scheduler

A C++20 distributed job scheduler inspired by Google's Borg.

**Status:** the scheduler core, job queue, placement and thread pool are
implemented and pass the test suite. Networking, the apps and the worker are
not written yet.

## Layout

| Path | Contents |
|---|---|
| `proto/scheduler.proto` | gRPC interface (not yet wired into the build) |
| `include/ds/` | Headers. Behaviour is specified in their comments |
| `src/` | Core logic, no networking |
| `apps/` | Scheduler, worker and client entry points |
| `tests/` | GoogleTest suite |

## Build and test

Needs CMake and GoogleTest (`brew install cmake googletest`).

```bash
cmake -S . -B build && cmake --build build -j && ctest --test-dir build --output-on-failure
```

## Testing a concurrent system

Thread interleaving is not deterministic, so the suite is split by what each
layer can promise.

| ctest label | Determinism | What it checks |
|---|---|---|
| `unit` | Full | Exact decisions, using a manual clock and fixed tie-breaks |
| `simulation` | Full, per seed | Invariants after every step of random event sequences |
| `concurrency` | Interleaving varies | Only properties true under every interleaving |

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
2. gRPC wiring and the three apps, with end-to-end tests
