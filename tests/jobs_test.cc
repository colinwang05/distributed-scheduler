#include <gtest/gtest.h>

#include <atomic>
#include <stdexcept>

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

TEST(Jobs, UnimplementedTypesThrow) {
  for (auto type : {JobType::kMatrixMultiply, JobType::kSort, JobType::kMonteCarlo}) {
    JobSpec spec = test::job(1);
    spec.type = type;
    EXPECT_THROW(make_job(spec), std::invalid_argument);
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
