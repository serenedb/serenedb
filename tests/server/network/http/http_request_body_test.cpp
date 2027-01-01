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
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/debug/fault_points.hpp"
#include "server/network/http/client.hpp"
#include "tests/server/network/http/test_server.hpp"

namespace irs::http {
namespace {

TEST(HttpRequestBodyTest, PutsEmptyWholeAndSplitBodiesInOrder) {
  test::Server server{[](const std::string& head, const std::string& body) {
    EXPECT_TRUE(head.starts_with("PUT /object "));
    EXPECT_TRUE(
      head.contains("Content-Length: " + std::to_string(body.size()) + "\r\n"));
    return test::Reply{test::Ok(body)};
  }};
  const auto url = server.Url("/object");
  const auto check = [&](std::span<const std::span<const char>> pieces,
                         std::string_view expected) {
    const auto response =
      Fetch({.method = Method::Put, .url = url, .body = pieces}, {});
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(response.body, expected);
  };
  constexpr std::string_view body = "abcdefghij";
  const std::span<const char> bytes(body);
  const std::span<const char> pieces[] = {bytes.first(3), bytes.subspan(3, 0),
                                          bytes.subspan(3, 4), bytes.last(3)};
  check({}, "");
  check(std::span(pieces).subspan(2, 1), "defg");
  check(pieces, body);
  for (size_t chunk = 1; chunk <= body.size() + 1; ++chunk) {
    SCOPED_TRACE(chunk);
    std::vector<std::span<const char>> chunks;
    for (size_t offset = 0; offset < body.size(); offset += chunk) {
      chunks.emplace_back(body.substr(offset, chunk));
    }
    check(chunks, body);
  }
}

TEST(HttpRequestBodyTest, ResendsAllPiecesAfterRedirect) {
  test::Server server{[](const std::string& head, const std::string& body) {
    EXPECT_EQ(body, "abcdefghij");
    if (head.starts_with("PUT /first ")) {
      return test::Reply{
        "HTTP/1.1 307 Temporary Redirect\r\nLocation: /last\r\nContent-Length: "
        "0\r\n\r\n"};
    }
    EXPECT_TRUE(head.starts_with("PUT /last "));
    return test::Reply{test::Ok(body)};
  }};
  const std::span<const char> pieces[] = {
    {"abc", 3}, {"", 0}, {"defg", 4}, {"hij", 3}};
  const auto response = Fetch(
    {.method = Method::Put, .url = server.Url("/first"), .body = pieces}, {});
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "abcdefghij");
  EXPECT_EQ(server.Requests(), 2);
}

TEST(HttpRequestBodyTest, ReconnectsForAnUnsentPostOnAStalePooledSocket) {
  test::Server server{[](const std::string& head, const std::string& body) {
    if (head.starts_with("GET ")) {
      return test::Reply{test::Ok("ready")};
    }
    EXPECT_TRUE(head.starts_with("POST /upload "));
    return test::Reply{test::Ok(body)};
  }};
  const Options options{.retries = 0};
  const auto url = server.Url("/upload");
  ASSERT_EQ(Fetch({.url = url}, options).body, "ready");

  constexpr std::string_view kClosed = "http_reused_connection_closed";
  if (!duckdb::FaultPoints::Arm(kClosed)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [&] { duckdb::FaultPoints::Disarm(kClosed); };
  const std::span<const char> payload[] = {{"data", 4}};
  const auto post =
    Fetch({.method = Method::Post, .url = url, .body = payload}, options);
  ASSERT_EQ(post.status, 200) << post.error;
  EXPECT_EQ(post.body, "data");
  EXPECT_EQ(server.Accepted(), 2);
  EXPECT_EQ(server.Requests(), 2);
}

TEST(HttpRequestBodyTest,
     ReplaysOnlyRepeatableUploadsWithNoReplyOnPooledSockets) {
  struct Case {
    Method method;
    std::string first_reply;
    bool replay;
  };
  for (const auto& [method, first_reply, replay] :
       {Case{Method::Put, "", true},
        Case{Method::Put, "HTTP/1.1 200 OK\r\n", false},
        Case{Method::Post, "", false}}) {
    SCOPED_TRACE(MethodName(method));
    SCOPED_TRACE(first_reply);
    std::atomic<int> uploads = 0;
    test::Server server{[&](const std::string& head, const std::string& body) {
      if (head.starts_with("GET ")) {
        return test::Reply{test::Ok("ready")};
      }
      EXPECT_TRUE(head.starts_with(MethodName(method)));
      EXPECT_EQ(body, "data");
      if (++uploads == 1) {
        return test::Reply{first_reply, true};
      }
      return test::Reply{test::Ok(body)};
    }};
    const Options options{.retries = 0};
    const auto url = server.Url("/upload");
    ASSERT_EQ(Fetch({.url = url}, options).body, "ready");
    const std::span<const char> payload[] = {{"data", 4}};
    const auto result =
      Fetch({.method = method, .url = url, .body = payload}, options);
    EXPECT_EQ(server.Accepted(), replay ? 2 : 1);
    EXPECT_EQ(uploads.load(), replay ? 2 : 1);
    EXPECT_FALSE(result.unsent);
    if (replay) {
      ASSERT_EQ(result.status, 200) << result.error;
      EXPECT_EQ(result.body, "data");
    } else {
      EXPECT_EQ(result.status, 0);
      EXPECT_FALSE(result.error.empty());
    }
  }
}

TEST(HttpRequestBodyTest, RetriesPostOnlyUntilItHasBeenSent) {
  RetryBudget unsent{2, std::chrono::milliseconds{0}, 1};
  const auto rejected = Fetch({.method = Method::Post,
                               .url = "http://bad host/upload",
                               .budget = &unsent},
                              {});
  EXPECT_TRUE(rejected.unsent);
  EXPECT_FALSE(rejected.error.empty());
  EXPECT_FALSE(unsent.Allows(false));

  test::Server server{[](const std::string& head, const std::string& body) {
    EXPECT_TRUE(head.starts_with("POST /upload "));
    EXPECT_EQ(body, "data");
    return test::Reply{.bytes = "", .close = true};
  }};
  RetryBudget sent{2, std::chrono::milliseconds{0}, 1};
  const std::span<const char> payload[] = {{"data", 4}};
  const auto dropped = Fetch({.method = Method::Post,
                              .url = server.Url("/upload"),
                              .body = payload,
                              .budget = &sent},
                             {});
  EXPECT_FALSE(dropped.unsent);
  EXPECT_FALSE(dropped.error.empty());
  EXPECT_TRUE(sent.Allows(false));
  EXPECT_EQ(server.Requests(), 1);
}

TEST(HttpRequestBodyTest, PoolsConnectionsByTransportSettings) {
  const auto reply = [](const std::string&, const std::string&) {
    return test::Reply{test::Ok("ok")};
  };
  test::Server origin{reply};
  test::Server proxy{reply};
  test::Server alternate{reply};
  const auto url = origin.Url("/object");
  Options options;
  options.retries = 0;
  auto fetch = [&] {
    const auto result = Fetch({.url = url}, options);
    ASSERT_EQ(result.status, 200) << result.error;
  };
  fetch();
  options.user_agent = "changed";
  options.timeout = std::chrono::seconds{5};
  fetch();
  EXPECT_EQ(origin.Accepted(), 1);

  options.proxy = {.host = "127.0.0.1",
                   .port = proxy.Port(),
                   .username = "user",
                   .password = "password"};
  fetch();
  fetch();
  EXPECT_EQ(proxy.Accepted(), 1);
  options.proxy.username = "other";
  fetch();
  options.proxy.password = "different";
  fetch();
  EXPECT_EQ(proxy.Accepted(), 3);
  options.proxy.port = alternate.Port();
  fetch();
  EXPECT_EQ(alternate.Accepted(), 1);
  options.proxy = {};
  fetch();
  EXPECT_EQ(origin.Accepted(), 1);
}

}  // namespace
}  // namespace irs::http
