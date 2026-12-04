#include "ds/jobs.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <limits>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace ds {
namespace {

constexpr JobType kAllTypes[] = {JobType::kSleep, JobType::kMatrixMultiply,
                                 JobType::kSort, JobType::kMonteCarlo};

// The splitmix64 output function: scrambles the bits of x.
std::uint64_t mix(std::uint64_t x) {
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

std::uint64_t parse_uint(const std::string& text, std::uint64_t max, const char* what) {
  std::uint64_t value = 0;
  const char* end = text.data() + text.size();
  const auto [ptr, error] = std::from_chars(text.data(), end, value);
  if (text.empty() || error != std::errc() || ptr != end || value > max) {
    throw std::invalid_argument(std::string("invalid ") + what + ": '" + text + "'");
  }
  return value;
}

JobRun make_sleep(const JobSpec& spec) {
  constexpr std::uint64_t kOneDayMs = 24 * 60 * 60 * 1000;
  const std::chrono::milliseconds duration(
      parse_uint(spec.params, kOneDayMs, "sleep duration in milliseconds"));

  JobRun run;
  run.chunks = std::max<std::size_t>(1, spec.resources.cpu_cores);
  // Sleeps in short slices so that cancelling takes effect quickly.
  run.chunk = [duration](std::size_t, const std::atomic<bool>& cancelled) {
    constexpr std::chrono::milliseconds kSlice(10);
    const auto end = std::chrono::steady_clock::now() + duration;
    while (!cancelled) {
      const auto left = end - std::chrono::steady_clock::now();
      if (left <= std::chrono::steady_clock::duration::zero()) return;
      std::this_thread::sleep_for(std::min<std::chrono::steady_clock::duration>(left, kSlice));
    }
  };
  run.result = [duration] { return "slept " + std::to_string(duration.count()) + "ms"; };
  return run;
}

// How many elements a long loop handles between looks at the cancel flag.
constexpr std::size_t kCancelStride = 1 << 16;

struct SizeAndSeed {
  std::uint64_t size = 0;
  std::uint64_t seed = 0;
};

SizeAndSeed parse_size_and_seed(const std::string& params, const char* size_key,
                                std::uint64_t max_size) {
  const auto values = parse_params(params, {size_key, "seed"});
  const auto size = values.find(size_key);
  if (size == values.end()) {
    throw std::invalid_argument(std::string("missing param '") + size_key + "'");
  }
  if (size->second < 1 || size->second > max_size) {
    throw std::invalid_argument(std::string("param '") + size_key + "' must be from 1 to " +
                                std::to_string(max_size));
  }
  const auto seed = values.find("seed");
  return {size->second, seed == values.end() ? 0 : seed->second};
}

// One chunk per reserved core, but never more chunks than pieces of work.
std::size_t chunk_count(const JobSpec& spec, std::uint64_t pieces) {
  const std::uint64_t cores = std::max<std::uint32_t>(1, spec.resources.cpu_cores);
  return static_cast<std::size_t>(std::min(cores, pieces));
}

// Where part i of `parts` near-equal parts of [0, total) starts.
std::size_t part_start(std::uint64_t total, std::size_t parts, std::size_t i) {
  return static_cast<std::size_t>(total * i / parts);
}

// --- Matrix multiply -------------------------------------------------------

struct Matrices {
  std::mutex mutex;  // guards building a and b
  bool ready = false;
  std::vector<std::uint32_t> a, b;          // read-only once ready
  std::vector<std::uint64_t> row_checksums;  // each written by one chunk
};

// Builds the inputs once; whichever chunk gets here first does it.
void build_inputs(Matrices& m, std::size_t n, std::uint64_t seed,
                  const std::atomic<bool>& cancelled) {
  std::lock_guard lock(m.mutex);
  if (m.ready) return;
  m.a.resize(n * n);
  m.b.resize(n * n);
  for (std::size_t i = 0; i < n * n; ++i) {
    if (i % kCancelStride == 0 && cancelled) return;
    m.a[i] = static_cast<std::uint32_t>(random_value(seed, i));
    m.b[i] = static_cast<std::uint32_t>(random_value(seed, n * n + i));
  }
  m.ready = true;
}

JobRun make_matrix_multiply(const JobSpec& spec) {
  const auto [size, seed] = parse_size_and_seed(spec.params, "n", kMaxMatrixSize);
  const auto n = static_cast<std::size_t>(size);
  auto m = std::make_shared<Matrices>();
  m->row_checksums.resize(n);

  JobRun run;
  run.chunks = chunk_count(spec, n);
  run.chunk = [m, n, seed = seed, chunks = run.chunks](std::size_t i,
                                                       const std::atomic<bool>& cancelled) {
    if (cancelled) return;
    build_inputs(*m, n, seed, cancelled);
    std::vector<std::uint32_t> row(n);
    for (std::size_t r = part_start(n, chunks, i); r < part_start(n, chunks, i + 1); ++r) {
      if (cancelled) return;  // also covers inputs left unfinished by cancelling
      std::fill(row.begin(), row.end(), 0);
      // k before c, so that b is read along its rows.
      for (std::size_t k = 0; k < n; ++k) {
        const std::uint32_t left = m->a[r * n + k];
        for (std::size_t c = 0; c < n; ++c) row[c] += left * m->b[k * n + c];
      }
      std::uint64_t checksum = 0;
      for (std::uint32_t value : row) checksum = checksum_step(checksum, value);
      m->row_checksums[r] = checksum;
    }
  };
  run.result = [m, n] {
    std::uint64_t checksum = 0;
    for (std::uint64_t row : m->row_checksums) checksum = checksum_step(checksum, row);
    return "matrix-multiply n=" + std::to_string(n) + " checksum=" + std::to_string(checksum);
  };
  return run;
}

// --- Sort ------------------------------------------------------------------

// A merge sort that can be cancelled: std::sort on short runs, then merge passes
// that look at the flag as they go. Leaves `data` unsorted if cancelled.
void cancellable_sort(std::vector<std::uint64_t>& data, const std::atomic<bool>& cancelled) {
  const std::size_t n = data.size();
  for (std::size_t lo = 0; lo < n; lo += kCancelStride) {
    if (cancelled) return;
    std::sort(data.begin() + lo, data.begin() + std::min(n, lo + kCancelStride));
  }
  if (n <= kCancelStride) return;

  std::vector<std::uint64_t> merged(n);
  for (std::size_t width = kCancelStride; width < n; width *= 2) {
    std::size_t out = 0;
    for (std::size_t lo = 0; lo < n; lo += 2 * width) {
      const std::size_t mid = std::min(n, lo + width);
      const std::size_t hi = std::min(n, lo + 2 * width);
      std::size_t left = lo, right = mid;
      for (; out < hi; ++out) {
        if (out % kCancelStride == 0 && cancelled) return;
        const bool take_left = right == hi || (left < mid && data[left] <= data[right]);
        merged[out] = take_left ? data[left++] : data[right++];
      }
    }
    data.swap(merged);
  }
}

// Merges the sorted slices, checking the order of what comes out.
std::string merge_slices(const std::vector<std::vector<std::uint64_t>>& slices, std::size_t n) {
  using Head = std::pair<std::uint64_t, std::size_t>;  // next value, and its slice
  std::priority_queue<Head, std::vector<Head>, std::greater<>> heads;
  std::vector<std::size_t> next(slices.size(), 0);
  for (std::size_t i = 0; i < slices.size(); ++i) {
    if (!slices[i].empty()) heads.emplace(slices[i][0], i);
  }

  std::uint64_t checksum = 0, previous = 0;
  std::size_t count = 0;
  while (!heads.empty()) {
    const auto [value, i] = heads.top();
    heads.pop();
    if (value < previous) throw std::runtime_error("sort produced numbers out of order");
    previous = value;
    checksum = checksum_step(checksum, value);
    ++count;
    if (++next[i] < slices[i].size()) heads.emplace(slices[i][next[i]], i);
  }
  if (count != n) throw std::runtime_error("sort lost numbers");
  return "sort n=" + std::to_string(n) + " sorted checksum=" + std::to_string(checksum);
}

JobRun make_sort(const JobSpec& spec) {
  const auto [size, seed] = parse_size_and_seed(spec.params, "n", kMaxSortSize);
  const auto n = static_cast<std::size_t>(size);

  JobRun run;
  run.chunks = chunk_count(spec, n);
  // One slot per chunk, each written only by its own chunk.
  auto slices = std::make_shared<std::vector<std::vector<std::uint64_t>>>(run.chunks);
  run.chunk = [slices, n, seed = seed](std::size_t i, const std::atomic<bool>& cancelled) {
    if (cancelled) return;
    const std::size_t begin = part_start(n, slices->size(), i);
    std::vector<std::uint64_t> slice(part_start(n, slices->size(), i + 1) - begin);
    for (std::size_t j = 0; j < slice.size(); ++j) {
      if (j % kCancelStride == 0 && cancelled) return;
      slice[j] = random_value(seed, begin + j);
    }
    cancellable_sort(slice, cancelled);
    (*slices)[i] = std::move(slice);
  };
  run.result = [slices, n] { return merge_slices(*slices, n); };
  return run;
}

// --- Monte Carlo -----------------------------------------------------------

// How many of `samples` random points in a square fall inside the quarter circle.
// Integers only, and mt19937_64's output is fixed by the standard (unlike the
// standard distributions), so every platform counts the same.
std::uint64_t count_hits(std::uint64_t generator_seed, std::uint64_t samples) {
  constexpr std::uint64_t kRadiusSquared = std::uint64_t{1} << 62;
  std::mt19937_64 random(generator_seed);
  std::uint64_t hits = 0;
  for (std::uint64_t i = 0; i < samples; ++i) {
    const std::uint64_t x = random() >> 33;  // 31 bits, so x*x + y*y cannot overflow
    const std::uint64_t y = random() >> 33;
    if (x * x + y * y < kRadiusSquared) ++hits;
  }
  return hits;
}

JobRun make_monte_carlo(const JobSpec& spec) {
  const auto [samples, seed] = parse_size_and_seed(spec.params, "samples", kMaxSamples);
  const std::uint64_t blocks = (samples + kSampleBlock - 1) / kSampleBlock;

  JobRun run;
  run.chunks = chunk_count(spec, blocks);
  auto hits = std::make_shared<std::vector<std::uint64_t>>(run.chunks);
  run.chunk = [hits, blocks, samples = samples, seed = seed](
                  std::size_t i, const std::atomic<bool>& cancelled) {
    std::uint64_t found = 0;
    const std::size_t end = part_start(blocks, hits->size(), i + 1);
    for (std::size_t b = part_start(blocks, hits->size(), i); b < end; ++b) {
      if (cancelled) return;
      const std::uint64_t in_block = std::min(kSampleBlock, samples - b * kSampleBlock);
      found += count_hits(random_value(seed, b), in_block);
    }
    (*hits)[i] = found;
  };
  run.result = [hits, samples = samples] {
    std::uint64_t total = 0;
    for (std::uint64_t h : *hits) total += h;
    char pi[32];
    std::snprintf(pi, sizeof pi, "%.8f",
                  4.0 * static_cast<double>(total) / static_cast<double>(samples));
    return "monte-carlo samples=" + std::to_string(samples) + " pi=" + pi;
  };
  return run;
}

}  // namespace

const char* to_string(JobType type) {
  switch (type) {
    case JobType::kSleep: return "sleep";
    case JobType::kMatrixMultiply: return "matrix-multiply";
    case JobType::kSort: return "sort";
    case JobType::kMonteCarlo: return "monte-carlo";
  }
  return "unknown";
}

const char* to_string(JobState state) {
  switch (state) {
    case JobState::kPending: return "PENDING";
    case JobState::kAssigned: return "ASSIGNED";
    case JobState::kRunning: return "RUNNING";
    case JobState::kSucceeded: return "SUCCEEDED";
    case JobState::kFailed: return "FAILED";
  }
  return "UNKNOWN";
}

std::optional<JobType> parse_job_type(std::string_view name) {
  for (JobType type : kAllTypes) {
    if (name == to_string(type)) return type;
  }
  return std::nullopt;
}

std::map<std::string, std::uint64_t> parse_params(
    std::string_view text, std::initializer_list<std::string_view> keys) {
  std::map<std::string, std::uint64_t> values;
  if (text.empty()) return values;
  for (std::size_t begin = 0;;) {
    const std::size_t comma = text.find(',', begin);
    const std::string_view part = text.substr(begin, comma - begin);
    const std::size_t equals = part.find('=');
    if (equals == std::string_view::npos) {
      throw std::invalid_argument("expected key=value, got '" + std::string(part) + "'");
    }
    const std::string key(part.substr(0, equals));
    if (std::find(keys.begin(), keys.end(), key) == keys.end()) {
      throw std::invalid_argument("unknown param '" + key + "'");
    }
    const std::uint64_t value = parse_uint(std::string(part.substr(equals + 1)),
                                           std::numeric_limits<std::uint64_t>::max(), key.c_str());
    if (!values.emplace(key, value).second) {
      throw std::invalid_argument("param '" + key + "' given twice");
    }
    if (comma == std::string_view::npos) return values;
    begin = comma + 1;
  }
}

std::uint64_t random_value(std::uint64_t seed, std::uint64_t index) {
  // splitmix64, jumping straight to `index`. The seed is mixed first so that
  // neighbouring seeds do not give shifted copies of one sequence.
  return mix(mix(seed) + (index + 1) * 0x9e3779b97f4a7c15ULL);
}

std::uint64_t checksum_step(std::uint64_t checksum, std::uint64_t value) {
  return mix(checksum + 0x9e3779b97f4a7c15ULL + value);
}

JobRun make_job(const JobSpec& spec) {
  switch (spec.type) {
    case JobType::kSleep: return make_sleep(spec);
    case JobType::kMatrixMultiply: return make_matrix_multiply(spec);
    case JobType::kSort: return make_sort(spec);
    case JobType::kMonteCarlo: return make_monte_carlo(spec);
  }
  throw std::invalid_argument("unknown job type");
}

}  // namespace ds
