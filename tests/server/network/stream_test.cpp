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
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <span>
#include <thread>
#include <utility>

#include "server/network/io/thread_pool.hpp"
#include "server/network/stream.hpp"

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

  void AwaitInput() {
    pollfd input{
      .fd = _stream.Lowest().native_handle(), .events = POLLIN, .revents = 0};
    ASSERT_EQ(::poll(&input, 1, -1), 1);
  }

  IoThreadPool _pool{1};
  Stream _stream{_pool.Next()};
  int _listener = -1;
  int _peer = -1;
};

TEST_F(StreamWaitTest, DeadlineExpiresWithoutInput) {
  char byte = 0;
  size_t read = 0;
  const auto start = Clock::now();
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, start + 50ms, read),
            Stream::Status::Again);
  EXPECT_GE(Clock::now() - start, 50ms);
}

TEST_F(StreamWaitTest, PassedDeadlineOnlyReadsWhatArrived) {
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::now(), read),
            Stream::Status::Again);
  Send();
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Done);
  EXPECT_EQ(read, 1);
  EXPECT_EQ(byte, 'x');
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::now(), read),
            Stream::Status::Again);
}

TEST_F(StreamWaitTest, InputEndsTheWait) {
  std::thread sender{[&] {
    std::this_thread::sleep_for(20ms);
    Send();
  }};
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Done);
  EXPECT_EQ(read, 1);
  EXPECT_EQ(byte, 'x');
  sender.join();
}

TEST_F(StreamWaitTest, ClosedPeerEndsTheWait) {
  ::shutdown(_peer, SHUT_WR);
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::End);
}

TEST_F(StreamWaitTest, ClosedPeerEndsAnArmedWait) {
  std::thread closer{[&] {
    std::this_thread::sleep_for(20ms);
    ::shutdown(_peer, SHUT_WR);
  }};
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::End);
  closer.join();
}

TEST_F(StreamWaitTest, WakeEndsTheWait) {
  std::thread waker{[&] {
    std::this_thread::sleep_for(20ms);
    _stream.Wake();
  }};
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Again);
  waker.join();
  Send();
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Done);
  EXPECT_EQ(read, 1);
}

TEST_F(StreamWaitTest, WakeBeforeTheWaitIsKept) {
  _stream.Wake();
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Again);
  const auto start = Clock::now();
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, start + 20ms, read),
            Stream::Status::Again);
  EXPECT_GE(Clock::now() - start, 20ms);
}

TEST_F(StreamWaitTest, WakeAfterInputIsKeptForTheNextWait) {
  Send();
  AwaitInput();
  _stream.Wake();
  char byte = 0;
  size_t read = 0;
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Done);
  EXPECT_EQ(read, 1);
  EXPECT_EQ(_stream.ReadUntil({&byte, 1}, Clock::time_point::max(), read),
            Stream::Status::Again);
}

TEST_F(StreamWaitTest, WakeBetweenTwoReadsOfAWaitEndsIt) {
  std::thread sender{[&] {
    std::this_thread::sleep_for(20ms);
    Send();
  }};
  std::array<char, 8> bytes{};
  size_t read = 0;
  bool woken = false;
  const auto start = Clock::now();
  EXPECT_EQ(_stream.ReadUntil(bytes, start + 10s, read,
                              [&](std::span<const char>) {
                                if (!std::exchange(woken, true)) {
                                  Send();
                                  AwaitInput();
                                  _stream.Wake();
                                }
                                return false;
                              }),
            Stream::Status::Done);
  EXPECT_LT(Clock::now() - start, 5s);
  EXPECT_EQ(read, 2);
  sender.join();
}

TEST_F(StreamWaitTest, InterruptEndsABlockedReadAndEveryLaterWait) {
  std::thread interrupter{[&] {
    std::this_thread::sleep_for(20ms);
    _stream.Interrupt();
  }};
  char byte = 0;
  const auto start = Clock::now();
  EXPECT_EQ(_stream.ReadSome({&byte, 1}), -1);
  EXPECT_LT(Clock::now() - start, 5s);
  interrupter.join();
  EXPECT_EQ(_stream.ErrorCode(), asio_ns::error::interrupted);
  EXPECT_EQ(_stream.ReadSome({&byte, 1}), -1);
  EXPECT_EQ(_stream.ErrorCode(), asio_ns::error::interrupted);
}

}  // namespace
}  // namespace irs::network
