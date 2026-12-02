#include <gtest/gtest.h>

#include "ds/placement.h"

namespace ds {
namespace {

WorkerInfo worker(const char* id, std::uint32_t free_cores,
                  std::uint64_t free_mb = 16000, bool alive = true) {
  return {id, {8, 16000}, {free_cores, free_mb}, alive};
}

constexpr auto kSpread = PlacementPolicy::kLeastLoaded;
constexpr auto kPack = PlacementPolicy::kBinPacking;

TEST(Placement, LeastLoadedPicksTheEmptiestWorker) {
  EXPECT_EQ(choose_worker({worker("a", 6), worker("b", 3)}, {2, 100}, kSpread), "a");
}

TEST(Placement, BinPackingPicksTheTightestFit) {
  EXPECT_EQ(choose_worker({worker("a", 6), worker("b", 3)}, {2, 100}, kPack), "b");
}

TEST(Placement, LoadUsesWhicheverResourceIsScarcer) {
  // "a" has more free cores but is nearly out of memory.
  const std::vector<WorkerInfo> ws{worker("a", 8, 1000), worker("b", 4, 16000)};
  EXPECT_EQ(choose_worker(ws, {1, 500}, kSpread), "b");
  EXPECT_EQ(choose_worker(ws, {1, 500}, kPack), "a");
}

TEST(Placement, SkipsWorkersThatCannotFit) {
  const std::vector<WorkerInfo> ws{worker("a", 1), worker("b", 8, 50), worker("c", 4)};
  EXPECT_EQ(choose_worker(ws, {2, 100}, kPack), "c");
}

TEST(Placement, SkipsDeadWorkers) {
  const std::vector<WorkerInfo> ws{worker("a", 8, 16000, false), worker("b", 2)};
  EXPECT_EQ(choose_worker(ws, {2, 100}, kSpread), "b");
}

TEST(Placement, ReturnsNothingWhenNothingFits) {
  EXPECT_EQ(choose_worker({}, {1, 1}, kSpread), std::nullopt);
  EXPECT_EQ(choose_worker({worker("a", 1)}, {2, 100}, kSpread), std::nullopt);
}

TEST(Placement, ExactFitIsAllowed) {
  EXPECT_EQ(choose_worker({worker("a", 2, 100)}, {2, 100}, kPack), "a");
}

TEST(Placement, TiesDoNotDependOnInputOrder) {
  for (auto policy : {kSpread, kPack}) {
    EXPECT_EQ(choose_worker({worker("b", 4), worker("a", 4)}, {1, 100}, policy), "a");
    EXPECT_EQ(choose_worker({worker("a", 4), worker("b", 4)}, {1, 100}, policy), "a");
  }
}

}  // namespace
}  // namespace ds
