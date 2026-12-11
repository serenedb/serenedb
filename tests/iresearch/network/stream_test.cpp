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

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/network/stream.hpp>
#include <thread>

namespace irs::network {
namespace {

using namespace std::chrono_literals;

class StreamWaitTest : public ::testing::Test {
 protected:
  void SetUp() override {
    _pool.Start();
    _listener = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(_listener, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(
      ::bind(_listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
      0);
    socklen_t size = sizeof(address);
    ASSERT_EQ(
      ::getsockname(_listener, reinterpret_cast<sockaddr*>(&address), &size),
      0);
    ASSERT_EQ(::listen(_listener, 1), 0);
    ASSERT_TRUE(_stream.Connect("127.0.0.1", ntohs(address.sin_port)));
    _peer = ::accept(_listener, nullptr, nullptr);
    ASSERT_GE(_peer, 0);
  }

  void TearDown() override {
    _stream.Close();
    ::close(_peer);
    ::close(_listener);
    _pool.Stop();
  }

  void Send() { ASSERT_EQ(::send(_peer, "x", 1, MSG_NOSIGNAL), 1); }

  IoThreadPool _pool{1};
  Stream _stream{_pool.Next()};
  int _listener = -1;
  int _peer = -1;
};

TEST_F(StreamWaitTest, DeadlineExpiresWithoutInput) {
  const auto start = Clock::now();
  EXPECT_FALSE(_stream.WaitReadable(start + 50ms));
  EXPECT_GE(Clock::now() - start, 50ms);
}

TEST_F(StreamWaitTest, PassedDeadlineOnlyChecks) {
  EXPECT_FALSE(_stream.WaitReadable(Clock::now()));
  Send();
  EXPECT_TRUE(_stream.WaitReadable(Clock::time_point::max()));
  EXPECT_TRUE(_stream.WaitReadable(Clock::now()));
  char byte = 0;
  EXPECT_EQ(_stream.ReadSome({&byte, 1}), 1);
  EXPECT_FALSE(_stream.WaitReadable(Clock::now()));
}

TEST_F(StreamWaitTest, InputEndsTheWait) {
  std::thread sender{[&] {
    std::this_thread::sleep_for(20ms);
    Send();
  }};
  EXPECT_TRUE(_stream.WaitReadable(Clock::time_point::max()));
  sender.join();
}

TEST_F(StreamWaitTest, ClosedPeerEndsTheWait) {
  ::shutdown(_peer, SHUT_WR);
  EXPECT_TRUE(_stream.WaitReadable(Clock::time_point::max()));
  char byte = 0;
  EXPECT_EQ(_stream.ReadSome({&byte, 1}), 0);
}

TEST_F(StreamWaitTest, WakeEndsTheWait) {
  std::thread waker{[&] {
    std::this_thread::sleep_for(20ms);
    _stream.Wake();
  }};
  EXPECT_FALSE(_stream.WaitReadable(Clock::time_point::max()));
  waker.join();
  Send();
  EXPECT_TRUE(_stream.WaitReadable(Clock::time_point::max()));
}

TEST_F(StreamWaitTest, WakeBeforeTheWaitIsKept) {
  _stream.Wake();
  EXPECT_FALSE(_stream.WaitReadable(Clock::time_point::max()));
  const auto start = Clock::now();
  EXPECT_FALSE(_stream.WaitReadable(start + 20ms));
  EXPECT_GE(Clock::now() - start, 20ms);
}

TEST_F(StreamWaitTest, WakeAfterInputIsKeptForTheNextWait) {
  Send();
  EXPECT_TRUE(_stream.WaitReadable(Clock::time_point::max()));
  _stream.Wake();
  EXPECT_TRUE(_stream.WaitReadable(Clock::time_point::max()));
  char byte = 0;
  EXPECT_EQ(_stream.ReadSome({&byte, 1}), 1);
  EXPECT_FALSE(_stream.WaitReadable(Clock::time_point::max()));
}

}  // namespace
}  // namespace irs::network
