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

#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string_view>
#include <thread>
#include <yaclib/algo/wait_group.hpp>

#include "iresearch/utils/debug/fault_points.hpp"
#include "server/network/acceptor.hpp"
#include "server/network/io/asio_ns.hpp"
#include "server/network/io/thread_pool.hpp"

namespace sdb::test {
namespace {

constexpr std::string_view kOutOfDescriptors = "acceptor_out_of_descriptors";

struct Counters {
  std::atomic<uint32_t> sessions = 0;
  std::atomic<uint32_t> attempts = 0;
  absl::Notification started;
};

class CountingSession final {
 public:
  struct Deps {
    yaclib::WaitGroup<>* sessions = nullptr;
    Counters* counters = nullptr;
  };

  CountingSession(Deps& deps, irs::network::IoExecutor& exec)
    : _deps{deps}, _socket{exec.Context()} {
    _deps.counters->sessions.fetch_add(1, std::memory_order_relaxed);
  }

  asio_ns::ip::tcp::socket& Lowest() {
    _deps.counters->attempts.fetch_add(1, std::memory_order_relaxed);
    return _socket;
  }

  static void Start(std::shared_ptr<CountingSession> session) {
    session->_deps.counters->started.Notify();
    session->_deps.sessions->Done();
  }

 private:
  Deps& _deps;
  asio_ns::ip::tcp::socket _socket;
};

TEST(NetworkAcceptor, RunningOutOfDescriptorsPausesAcceptsAndKeepsTheSession) {
  if (!duckdb::FaultPoints::Arm(kOutOfDescriptors)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Disarm(kOutOfDescriptors); };
  irs::network::IoThreadPool pool{1};
  pool.Start();
  yaclib::WaitGroup<> sessions{1};
  Counters counters;
  CountingSession::Deps deps{.sessions = &sessions, .counters = &counters};
  auto acceptor = std::make_shared<network::Acceptor<CountingSession>>(
    pool, asio_ns::ip::tcp::endpoint{asio_ns::ip::make_address("127.0.0.1"), 0},
    deps);
  const auto port = acceptor->LocalEndpoint().port();
  acceptor->Start();
  std::this_thread::sleep_for(std::chrono::milliseconds{350});
  duckdb::FaultPoints::Disarm(kOutOfDescriptors);
  const auto failed_attempts = counters.attempts.load();
  const auto failed_sessions = counters.sessions.load();

  asio_ns::io_context client_io;
  asio_ns::ip::tcp::socket client{client_io};
  client.connect({asio_ns::ip::make_address("127.0.0.1"), port});
  const bool started =
    counters.started.WaitForNotificationWithTimeout(absl::Seconds(10));

  acceptor->Stop();
  sessions.Done();
  sessions.Wait();
  pool.Stop();

  EXPECT_GE(failed_attempts, 1);
  EXPECT_LE(failed_attempts, 10);
  EXPECT_EQ(failed_sessions, 1);
  EXPECT_TRUE(started);
}

}  // namespace
}  // namespace sdb::test
