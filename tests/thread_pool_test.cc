#include <gtest/gtest.h>

#include <atomic>
#include <stdexcept>
#include <thread>
#include <vector>

#include "ds/thread_pool.h"
#include "test_util.h"

namespace ds {
namespace {

using test::Event;

TEST(ThreadPool, ReportsSize) { EXPECT_EQ(ThreadPool(3).size(), 3u); }

TEST(ThreadPool, RejectsZeroThreads) {
  EXPECT_THROW(ThreadPool(0), std::invalid_argument);
}

TEST(ThreadPool, ConcurrentShutdownsAreSafe) {
  ThreadPool pool(2);
  std::atomic<int> ran{0};
  for (int i = 0; i < 100; ++i) pool.submit([&] { ++ran; });
  std::thread other([&] { pool.shutdown(); });
  pool.shutdown();
  other.join();
  EXPECT_EQ(ran, 100);
}

TEST(ThreadPool, ShutdownRunsEveryQueuedTask) {
  ThreadPool pool(4);
  std::atomic<int> ran{0};
  for (int i = 0; i < 10000; ++i) pool.submit([&] { ++ran; });
  pool.shutdown();
  EXPECT_EQ(ran, 10000);
}

TEST(ThreadPool, RunsTasksInParallel) {
  // Each task waits for the other, which only works if two run at once.
  Event first, second;
  std::atomic<int> met{0};
  ThreadPool pool(2);
  pool.submit([&] { first.set(); if (second.wait()) ++met; });
  pool.submit([&] { second.set(); if (first.wait()) ++met; });
  pool.shutdown();
  EXPECT_EQ(met, 2);
}

TEST(ThreadPool, TasksCanSubmitTasks) {
  Event done;
  ThreadPool pool(1);
  pool.submit([&] { pool.submit([&] { done.set(); }); });
  EXPECT_TRUE(done.wait());
}

TEST(ThreadPool, ThrowingTaskDoesNotKillItsThread) {
  Event done;
  ThreadPool pool(1);
  pool.submit([] { throw std::runtime_error("boom"); });
  pool.submit([&] { done.set(); });
  EXPECT_TRUE(done.wait());
}

TEST(ThreadPool, SubmitAfterShutdownThrows) {
  ThreadPool pool(1);
  pool.shutdown();
  pool.shutdown();
  try {
    pool.submit([] {});
    FAIL() << "expected std::runtime_error";
  } catch (const std::runtime_error&) {
  }
}

TEST(ThreadPool, ManyProducers) {
  ThreadPool pool(4);
  std::atomic<int> ran{0};
  std::vector<std::thread> producers;
  pool.submit([] {});  // fail here, not on a producer thread, if unimplemented
  for (int p = 0; p < 8; ++p)
    producers.emplace_back([&] {
      for (int i = 0; i < 1000; ++i) pool.submit([&] { ++ran; });
    });
  for (auto& t : producers) t.join();
  pool.shutdown();
  EXPECT_EQ(ran, 8000);
}

TEST(RunChunks, RunsEachChunkOnceThenSignalsDone) {
  std::vector<std::atomic<int>> hits(500);
  std::atomic<int> done_calls{0};
  std::atomic<int> unfinished_at_done{-1};
  Event done;
  ThreadPool pool(4);
  run_chunks(
      pool, hits.size(), 4, [&](std::size_t i) { ++hits[i]; },
      [&] {
        int missing = 0;
        for (auto& h : hits) missing += h == 0;
        unfinished_at_done = missing;
        ++done_calls;
        done.set();
      });
  ASSERT_TRUE(done.wait());
  pool.shutdown();
  EXPECT_EQ(done_calls, 1);
  EXPECT_EQ(unfinished_at_done, 0);
  for (auto& h : hits) EXPECT_EQ(h, 1);
}

TEST(RunChunks, NeverExceedsItsCoreReservation) {
  std::atomic<int> running{0}, peak{0};
  Event done;
  ThreadPool pool(8);
  run_chunks(
      pool, 200, 3,
      [&](std::size_t) {
        const int now = ++running;
        int seen = peak.load();
        while (now > seen && !peak.compare_exchange_weak(seen, now)) {}
        std::this_thread::yield();
        --running;
      },
      [&] { done.set(); });
  ASSERT_TRUE(done.wait());
  EXPECT_LE(peak, 3);
}

TEST(RunChunks, DoesNotDeadlockASingleThreadPool) {
  Event done;
  ThreadPool pool(1);
  pool.submit([&] { run_chunks(pool, 10, 4, [](std::size_t) {}, [&] { done.set(); }); });
  EXPECT_TRUE(done.wait());
}

TEST(RunChunks, ZeroChunksCompletesImmediately) {
  Event done;
  ThreadPool pool(1);
  run_chunks(pool, 0, 1, [](std::size_t) { ADD_FAILURE(); }, [&] { done.set(); });
  EXPECT_TRUE(done.wait());
}

}  // namespace
}  // namespace ds
