#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ds/jobs.h"
#include "test_util.h"

namespace ds {
namespace {

JobSpec sleep_job(const std::string& params, std::uint32_t cores = 1) {
  JobSpec spec = test::job(cores);
  spec.type = JobType::kSleep;
  spec.params = params;
  return spec;
}

TEST(Jobs, SleepUsesOneChunkPerCore) {
  const JobRun run = make_job(sleep_job("0", 3));
  EXPECT_EQ(run.chunks, 3u);
  const std::atomic<bool> cancelled{false};
  for (std::size_t i = 0; i < run.chunks; ++i) run.chunk(i, cancelled);
  EXPECT_EQ(run.result(), "slept 0ms");
}

TEST(Jobs, CancelledSleepReturnsEarly) {
  // A day-long sleep that is already cancelled must return, not hang the test.
  const JobRun run = make_job(sleep_job("86400000"));
  const std::atomic<bool> cancelled{true};
  run.chunk(0, cancelled);
}

TEST(Jobs, SleepRejectsBadParams) {
  for (const char* bad : {"", "abc", "5x", "-1", "86400001"}) {
    EXPECT_THROW(make_job(sleep_job(bad)), std::invalid_argument) << bad;
  }
}

TEST(Params, ParsesKeysInAnyOrder) {
  const auto values = parse_params("seed=7,n=512", {"n", "seed"});
  EXPECT_EQ(values, (std::map<std::string, std::uint64_t>{{"n", 512}, {"seed", 7}}));
  EXPECT_TRUE(parse_params("", {"n"}).empty());
  EXPECT_EQ(parse_params("n=18446744073709551615", {"n"}).at("n"), UINT64_MAX);
}

TEST(Params, RejectsBadText) {
  for (const char* bad : {"n", "n=", "=1", "n=x", "n=-1", "n=1x", "n= 1", "m=1", "n=1,n=2",
                          "n=1,", ",n=1", "n=1,,seed=2", "n=18446744073709551616"}) {
    EXPECT_THROW(parse_params(bad, {"n", "seed"}), std::invalid_argument) << bad;
  }
}

JobSpec typed_job(JobType type, const std::string& params, std::uint32_t cores = 1) {
  JobSpec spec = test::job(cores);
  spec.type = type;
  spec.params = params;
  return spec;
}

// Runs the chunks last to first, since no result may depend on their order.
std::string run_job(JobType type, const std::string& params, std::uint32_t cores = 1) {
  const JobRun run = make_job(typed_job(type, params, cores));
  const std::atomic<bool> cancelled{false};
  for (std::size_t i = run.chunks; i-- > 0;) run.chunk(i, cancelled);
  return run.result();
}

TEST(Jobs, MatrixMultiplyMatchesAStraightforwardProduct) {
  constexpr std::size_t n = 17;
  constexpr std::uint64_t seed = 5;
  std::uint64_t checksum = 0;
  for (std::size_t r = 0; r < n; ++r) {
    std::uint64_t row = 0;
    for (std::size_t c = 0; c < n; ++c) {
      std::uint32_t sum = 0;
      for (std::size_t k = 0; k < n; ++k) {
        sum += static_cast<std::uint32_t>(random_value(seed, r * n + k)) *
               static_cast<std::uint32_t>(random_value(seed, n * n + k * n + c));
      }
      row = checksum_step(row, sum);
    }
    checksum = checksum_step(checksum, row);
  }
  EXPECT_EQ(run_job(JobType::kMatrixMultiply, "n=17,seed=5", 3),
            "matrix-multiply n=17 checksum=" + std::to_string(checksum));
}

TEST(Jobs, SortMatchesStdSort) {
  // Large enough that each of three chunks needs more than one merge pass.
  for (const std::size_t n : {std::size_t{1}, std::size_t{1000}, std::size_t{700'001}}) {
    std::vector<std::uint64_t> numbers(n);
    for (std::size_t i = 0; i < n; ++i) numbers[i] = random_value(9, i);
    std::sort(numbers.begin(), numbers.end());
    std::uint64_t checksum = 0;
    for (std::uint64_t value : numbers) checksum = checksum_step(checksum, value);

    const std::string size = std::to_string(n);
    EXPECT_EQ(run_job(JobType::kSort, "n=" + size + ",seed=9", 3),
              "sort n=" + size + " sorted checksum=" + std::to_string(checksum));
  }
}

TEST(Jobs, MonteCarloEstimatesPi) {
  const std::string result = run_job(JobType::kMonteCarlo, "samples=1000000,seed=1", 4);
  const std::string prefix = "monte-carlo samples=1000000 pi=";
  ASSERT_EQ(result.substr(0, prefix.size()), prefix);
  EXPECT_NEAR(std::stod(result.substr(prefix.size())), 3.14159265, 0.01);

  const std::string one = run_job(JobType::kMonteCarlo, "samples=1");
  EXPECT_TRUE(one == "monte-carlo samples=1 pi=0.00000000" ||
              one == "monte-carlo samples=1 pi=4.00000000")
      << one;
}

struct Sample {
  JobType type;
  const char* params;
};

// Sizes that do not divide evenly among the cores.
const Sample kSamples[] = {{JobType::kMatrixMultiply, "n=31,seed=3"},
                           {JobType::kSort, "n=100003,seed=3"},
                           {JobType::kMonteCarlo, "samples=300007,seed=3"}};

TEST(Jobs, ResultsDoNotDependOnCoresOrReruns) {
  for (const auto& [type, params] : kSamples) {
    const std::string expected = run_job(type, params, 1);
    for (std::uint32_t cores : {1u, 2u, 3u, 8u, 64u}) {
      EXPECT_EQ(run_job(type, params, cores), expected) << params << " on " << cores;
    }
  }
}

TEST(Jobs, ResultsDependOnTheSeed) {
  for (const auto& [type, params] : kSamples) {
    std::string other = params;
    other.back() = '4';
    EXPECT_NE(run_job(type, params), run_job(type, other)) << params;
  }
  EXPECT_EQ(run_job(JobType::kSort, "n=100"), run_job(JobType::kSort, "n=100,seed=0"));
}

TEST(Jobs, ChunksRunConcurrently) {
  for (const auto& [type, params] : kSamples) {
    const std::string expected = run_job(type, params, 4);
    const JobRun run = make_job(typed_job(type, params, 4));
    const std::atomic<bool> cancelled{false};
    std::vector<std::thread> threads;
    for (std::size_t i = 0; i < run.chunks; ++i) {
      threads.emplace_back([&, i] { run.chunk(i, cancelled); });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(run.result(), expected) << params;
  }
}

TEST(Jobs, NeverMoreChunksThanPiecesOfWork) {
  EXPECT_EQ(make_job(typed_job(JobType::kMatrixMultiply, "n=2", 8)).chunks, 2u);
  EXPECT_EQ(make_job(typed_job(JobType::kSort, "n=3", 8)).chunks, 3u);
  EXPECT_EQ(make_job(typed_job(JobType::kMonteCarlo, "samples=65537", 8)).chunks, 2u);
}

TEST(Jobs, CancelledChunksReturnEarly) {
  // The largest jobs allowed: finishing any of these would exceed the timeout.
  const std::atomic<bool> cancelled{true};
  for (const JobSpec& spec :
       {typed_job(JobType::kMatrixMultiply, "n=" + std::to_string(kMaxMatrixSize)),
        typed_job(JobType::kSort, "n=" + std::to_string(kMaxSortSize)),
        typed_job(JobType::kMonteCarlo, "samples=" + std::to_string(kMaxSamples))}) {
    const JobRun run = make_job(spec);
    run.chunk(0, cancelled);
  }
}

TEST(Jobs, CancellingARunningChunkStopsIt) {
  for (const JobSpec& spec :
       {typed_job(JobType::kMatrixMultiply, "n=" + std::to_string(kMaxMatrixSize)),
        typed_job(JobType::kSort, "n=" + std::to_string(kMaxSortSize)),
        typed_job(JobType::kMonteCarlo, "samples=" + std::to_string(kMaxSamples))}) {
    const JobRun run = make_job(spec);
    std::atomic<bool> cancelled{false};
    test::Event started;
    std::thread worker([&] {
      started.set();
      run.chunk(0, cancelled);
    });
    EXPECT_TRUE(started.wait());
    cancelled = true;
    worker.join();
  }
}

TEST(Jobs, RejectsBadOrOversizedParams) {
  const std::pair<JobType, std::uint64_t> limits[] = {
      {JobType::kMatrixMultiply, kMaxMatrixSize},
      {JobType::kSort, kMaxSortSize},
      {JobType::kMonteCarlo, kMaxSamples}};
  for (const auto& [type, max] : limits) {
    const std::string key = type == JobType::kMonteCarlo ? "samples" : "n";
    EXPECT_NO_THROW(make_job(typed_job(type, key + "=" + std::to_string(max))));
    for (const std::string& bad :
         {std::string(), std::string("seed=1"), std::string("100"), key + "=0",
          key + "=" + std::to_string(max + 1), key + "=5,extra=1"}) {
      EXPECT_THROW(make_job(typed_job(type, bad)), std::invalid_argument)
          << to_string(type) << " '" << bad << "'";
    }
  }
}

TEST(Jobs, TypeNamesRoundTrip) {
  for (auto type : {JobType::kSleep, JobType::kMatrixMultiply, JobType::kSort,
                    JobType::kMonteCarlo}) {
    EXPECT_EQ(parse_job_type(to_string(type)), type);
  }
  EXPECT_FALSE(parse_job_type("nope").has_value());
}

}  // namespace
}  // namespace ds
