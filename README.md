# Distributed Job Scheduler

A C++20 distributed job scheduler inspired by Google's Borg.

**Status:** skeleton. Interfaces and tests exist; the implementations are stubs
that throw `ds::NotImplemented`, so most tests are expected to fail.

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

1. `job_queue.cc`
2. `placement.cc`
3. `scheduler_core.cc`
4. `thread_pool.cc`
5. gRPC wiring and the three apps, with end-to-end tests
