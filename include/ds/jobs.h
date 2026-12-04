#pragma once

// The built-in job types, and how a worker runs each one.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "ds/job.h"

namespace ds {

const char* to_string(JobType type);    // "sleep", "matrix-multiply", ...
const char* to_string(JobState state);  // "PENDING", "RUNNING", ...
std::optional<JobType> parse_job_type(std::string_view name);

// A job split into chunks that can run in parallel.
//
// chunk(i, cancelled) does part i. Cancellation is cooperative: a chunk that
// runs for long must check `cancelled` every few milliseconds and return early
// once it is true. A chunk may throw; the worker catches it, cancels the rest
// and reports the job as failed with the exception's message.
//
// result() is called once, only after every chunk returned without the job
// being cancelled. It may throw too.
struct JobRun {
  using Chunk = std::function<void(std::size_t, const std::atomic<bool>& cancelled)>;

  std::size_t chunks = 0;
  Chunk chunk;
  std::function<std::string()> result;
};

// Parses "key=value,key=value", where every value is a whole number that fits in
// 64 bits. Empty text gives an empty map. Throws std::invalid_argument for a key
// not in `keys`, a repeated key, a bad number or a part without '='. Spaces are
// not skipped.
std::map<std::string, std::uint64_t> parse_params(
    std::string_view text, std::initializer_list<std::string_view> keys);

// The number at position `index` of the pseudo-random sequence for `seed`. The
// same on every platform, and any position can be computed on its own.
std::uint64_t random_value(std::uint64_t seed, std::uint64_t index);

// Folds `value` into a checksum. Order matters. Checksums start at 0.
std::uint64_t checksum_step(std::uint64_t checksum, std::uint64_t value);

constexpr std::uint64_t kMaxMatrixSize = 2048;
constexpr std::uint64_t kMaxSortSize = 10'000'000;
constexpr std::uint64_t kMaxSamples = 1'000'000'000;

// Samples that share one random generator in a Monte Carlo job.
constexpr std::uint64_t kSampleBlock = 1 << 16;

// Throws std::invalid_argument for bad params. It does no heavy work itself:
// inputs are generated inside the chunks.
//
// The result of every type depends only on params, never on the number of
// cores, the thread that ran a chunk or the platform.
//
// kSleep: params is a whole number of milliseconds, at most one day, e.g.
// "500". One chunk per reserved core, each sleeping that long, so the job holds
// all its cores for the duration.
//
// The other types take parse_params text. `seed` is optional and defaults to 0;
// the size is required, at least 1 and at most the limit above. They use at most
// one chunk per reserved core.
//
// kMatrixMultiply: "n=512,seed=7". Multiplies two n x n matrices of 32-bit
// unsigned integers, wrapping on overflow. Element (r, c) of the first is the low
// 32 bits of random_value(seed, r*n + c); the second continues the sequence at
// n*n. Each chunk computes a block of output rows. The checksum folds each row's
// elements into a row checksum, then folds the row checksums in order.
// Result: "matrix-multiply n=512 checksum=<number>".
//
// kSort: "n=1000000,seed=7". Sorts random_value(seed, 0..n-1). Chunks sort
// slices; result() merges them, checks the order and checksums the sorted
// numbers. Result: "sort n=1000000 sorted checksum=<number>".
//
// kMonteCarlo: "samples=1000000,seed=7". Estimates pi from random points in a
// square. Samples are split into blocks of kSampleBlock, each with its own
// generator seeded by random_value(seed, block).
// Result: "monte-carlo samples=1000000 pi=<estimate, 8 decimals>".
//
// Every chunk stops within a few milliseconds of being cancelled. result() of a
// sort job merges on one thread and cannot be cancelled.
JobRun make_job(const JobSpec& spec);

}  // namespace ds
