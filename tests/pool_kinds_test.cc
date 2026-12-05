// Stress tests run against both pool kinds. thread_pool_test.cc covers the
// interface with the default kind and stays unchanged across versions.
#include <gtest/gtest.h>

#include <atomic>
#include <stdexcept>
#include <thread>
#include <vector>

#include "ds/thread_pool.h"
#include "test_util.h"

namespace ds {
namespace {

class PoolKinds : public ::testing::TestWithParam<PoolKind> {};

void spawn_tree(ThreadPool& pool, int depth, std::atomic<int>& ran, test::Event& done,
                int total) {
  if (depth > 0) {
    for (int i = 0; i < 2; ++i) {
      pool.submit([&pool, depth, &ran, &done, total] {
        spawn_tree(pool, depth - 1, ran, done, total);
      });
    }
  }
  if (++ran == total) done.set();
}

TEST_P(PoolKinds, ForkJoinRunsEveryTaskOnce) {
  constexpr int kDepth = 12;
  constexpr int kTotal = (2 << kDepth) - 1;
  std::atomic<int> ran{0};
  test::Event done;
  ThreadPool pool(4, GetParam());
  pool.submit([&] { spawn_tree(pool, kDepth, ran, done, kTotal); });
  ASSERT_TRUE(done.wait());
  pool.shutdown();
  EXPECT_EQ(ran, kTotal);
}

TEST_P(PoolKinds, WorkSpreadsFromOneThread) {
  // One task queues work that blocks until every pool thread has joined in,
  // so it only finishes if the other threads take (steal) it.
  constexpr int kThreads = 4;
  std::atomic<int> arrived{0};
  test::Event all_arrived;
  ThreadPool pool(kThreads, GetParam());  // last, so it is joined before they go
  pool.submit([&] {
    for (int i = 0; i < kThreads; ++i) {
      pool.submit([&] {
        if (++arrived == kThreads) all_arrived.set();
        all_arrived.wait();
      });
    }
  });
  EXPECT_TRUE(all_arrived.wait());
}

TEST_P(PoolKinds, EverySubmitThatReturnsRunsEvenDuringShutdown) {
  for (int round = 0; round < 20; ++round) {
    ThreadPool pool(3, GetParam());
    std::atomic<int> accepted{0}, ran{0};
    std::vector<std::thread> producers;
    for (int p = 0; p < 3; ++p) {
      producers.emplace_back([&] {
        for (int i = 0; i < 2000; ++i) {
          try {
            pool.submit([&] { ++ran; });
            ++accepted;
          } catch (const std::runtime_error&) {
            return;  // shut down
          }
        }
      });
    }
    std::this_thread::yield();
    pool.shutdown();
    for (auto& t : producers) t.join();
    EXPECT_EQ(ran, accepted) << "round " << round;
  }
}

TEST_P(PoolKinds, IdleThreadsWakeForLaterWork) {
  ThreadPool pool(4, GetParam());
  for (int i = 0; i < 200; ++i) {
    test::Event done;
    pool.submit([&] { done.set(); });
    ASSERT_TRUE(done.wait()) << i;
  }
}

INSTANTIATE_TEST_SUITE_P(, PoolKinds,
                         ::testing::Values(PoolKind::kSharedQueue, PoolKind::kWorkStealing),
                         [](const auto& info) {
                           return info.param == PoolKind::kSharedQueue ? "Shared" : "Stealing";
                         });

}  // namespace
}  // namespace ds
