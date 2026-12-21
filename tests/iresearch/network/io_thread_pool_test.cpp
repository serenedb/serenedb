////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <iresearch/network/io_thread_pool.hpp>
#include <thread>
#include <tuple>
#include <vector>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/on.hpp>

namespace irs::network {
namespace {

TEST(IoThreadPoolTest, ResumesOnIoThread) {
  IoThreadPool pool{1};
  pool.Start();
  auto& executor = pool.Next();

  const auto test_tid = std::this_thread::get_id();
  std::thread::id io_tid{};
  const auto resume_on_io = [&]() -> yaclib::Future<> {
    co_await yaclib::On(executor);
    io_tid = std::this_thread::get_id();
    co_return {};
  };
  [[maybe_unused]] const auto result = resume_on_io().Get();

  EXPECT_NE(io_tid, std::thread::id{});
  EXPECT_NE(io_tid, test_tid);
  pool.Stop();
}

TEST(IoThreadPoolTest, RequestStopWakesAnArmedDelay) {
  IoThreadPool pool{1};
  pool.Start();
  auto armed = pool.Delay(std::chrono::hours{1});
  EXPECT_FALSE(armed.Ready());
  EXPECT_FALSE(pool.IsStopping());
  pool.RequestStop();
  EXPECT_TRUE(pool.IsStopping());
  EXPECT_TRUE(std::move(armed).Get());
  EXPECT_TRUE(pool.Delay(std::chrono::hours{1}).Get());
}

TEST(IoThreadPoolTest, DelaysRacingRequestStopAllComplete) {
  IoThreadPool pool{1};
  pool.Start();
  std::atomic_bool done = false;
  std::atomic_uint64_t delays = 0;
  std::vector<std::thread> loops;
  for (int i = 0; i < 4; ++i) {
    loops.emplace_back([&] {
      while (!done.load(std::memory_order_acquire)) {
        std::ignore = pool.Delay(std::chrono::microseconds{1}).Get();
        delays.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  while (delays.load(std::memory_order_relaxed) < 1000) {
    std::this_thread::yield();
  }
  pool.RequestStop();
  EXPECT_TRUE(pool.Delay(std::chrono::hours{1}).Get());
  done.store(true, std::memory_order_release);
  for (auto& loop : loops) {
    loop.join();
  }
}

TEST(IoThreadPoolTest, WaitsForTheHandlerEachThreadRuns) {
  IoThreadPool pool{2};
  pool.Start();
  std::atomic_uint32_t finished = 0;
  for (uint32_t i = 0; i < pool.Size(); ++i) {
    absl::Notification entered;
    asio_ns::post(pool.Next().Context(), [&] {
      entered.Notify();
      absl::SleepFor(absl::Milliseconds(100));
      finished.fetch_add(1, std::memory_order_relaxed);
    });
    entered.WaitForNotification();
  }
  pool.RequestStop();
  pool.WaitForRunningHandlers();
  EXPECT_EQ(finished.load(std::memory_order_relaxed), pool.Size());
}

TEST(IoThreadPoolTest, WaitsForTheDelaysAStopCancels) {
  IoThreadPool pool{1};
  pool.Start();
  std::atomic_bool finished = false;
  pool.Delay(std::chrono::hours{1}).DetachInline([&] {
    absl::SleepFor(absl::Milliseconds(100));
    finished.store(true, std::memory_order_relaxed);
  });
  absl::Notification entered;
  asio_ns::post(pool.Next().Context(), [&] {
    entered.Notify();
    absl::SleepFor(absl::Milliseconds(100));
  });
  entered.WaitForNotification();
  pool.RequestStop();
  pool.WaitForRunningHandlers();
  EXPECT_TRUE(finished.load(std::memory_order_relaxed));
}

TEST(IoThreadPoolTest, ADelayOfNothingIsReadyAtOnce) {
  IoThreadPool pool{1};
  pool.Start();
  EXPECT_TRUE(pool.Delay(std::chrono::seconds{0}).Ready());
}

}  // namespace
}  // namespace irs::network
