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

#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <iresearch/http/client.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/connection.hpp>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "network/http_server.hpp"
#include "test_resources.hpp"

namespace irs::http {
namespace {

using test::Certificate;
using test::Ok;
using test::Reply;
using test::Server;

Options Fast() {
  Options options;
  options.retry_wait = std::chrono::milliseconds{1};
  options.timeout = std::chrono::milliseconds{5000};
  return options;
}

TEST(HttpClientTest, KeepsTheConnectionAlive) {
  Server server{
    [](const std::string&, const std::string&) { return Reply{Ok("hello")}; }};
  const auto url = server.Url("/a");
  for (int i = 0; i < 3; ++i) {
    auto response = Fetch({.url = url}, Fast());
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(response.body, "hello");
    EXPECT_EQ(response.Find("content-length"), "5");
  }
  EXPECT_EQ(server.Accepted(), 1);
  EXPECT_EQ(server.Requests(), 3);
}

TEST(HttpClientTest, WritesATargetThatServersAccept) {
  Server server{[](const std::string& head, const std::string&) {
    return Reply{Ok(head.substr(0, head.find("\r\n")))};
  }};
  for (const auto& [path, line] :
       {std::pair{"", "GET / HTTP/1.1"},
        std::pair{"/a b", "GET /a%20b HTTP/1.1"},
        std::pair{"/a%20b?c d#e", "GET /a%20b?c%20d HTTP/1.1"},
        std::pair{"/a\r\nX-Injected: yes\r\nY:z",
                  "GET /a%0D%0AX-Injected:%20yes%0D%0AY:z HTTP/1.1"},
        std::pair{"/\xC3\xBC?<\"a\">\t{|}",
                  "GET /%C3%BC?%3C%22a%22%3E%09{|} HTTP/1.1"},
        std::pair{"?q=1", "GET /?q=1 HTTP/1.1"}}) {
    const auto response = Fetch({.url = server.Url(path)}, Fast());
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(response.body, line);
  }
}

TEST(HttpClientTest, RefusesAHostWithALineBreak) {
  Server server{
    [](const std::string&, const std::string&) { return Reply{Ok("")}; }};
  for (const std::string_view host :
       {"localhost\r\nX-Injected: yes\r\nY:1", "local host", "localhost\t"}) {
    const auto response =
      Fetch({.url = absl::StrCat("http://", host, "/")}, Fast());
    EXPECT_TRUE(response.error.starts_with("URL rejected: ")) << response.error;
  }
  EXPECT_EQ(server.Requests(), 0);
}

TEST(HttpClientTest, KeepsAtMostThePoolCapacityOfIdleConnections) {
  const auto capacity = PoolCapacity();
  SetPoolCapacity(2);
  auto serve = [](const std::string&, const std::string&) {
    return Reply{Ok("idle")};
  };
  Server first{serve};
  Server second{serve};
  Server third{serve};
  auto fetch = [](const Server& server) {
    auto response = Fetch({.url = server.Url("/")}, Fast());
    EXPECT_EQ(response.status, 200) << response.error;
  };
  fetch(first);
  fetch(second);
  fetch(third);
  fetch(second);
  EXPECT_EQ(second.Accepted(), 1);
  fetch(first);
  EXPECT_EQ(first.Accepted(), 2);
  SetPoolCapacity(1);
  EXPECT_EQ(PoolCapacity(), 1);
  fetch(first);
  EXPECT_EQ(first.Accepted(), 2);
  fetch(second);
  EXPECT_EQ(second.Accepted(), 2);
  fetch(third);
  EXPECT_EQ(third.Accepted(), 2);
  SetPoolCapacity(capacity);
}

TEST(HttpClientTest, DecodesChunkedAndCloseDelimitedBodies) {
  Server chunked{[](const std::string&, const std::string&) {
    return Reply{
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
      "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"};
  }};
  auto response = Fetch({.url = chunked.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "hello world");

  Server closing{[](const std::string&, const std::string&) {
    return Reply{"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nuntil close",
                 true};
  }};
  response = Fetch({.url = closing.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "until close");

  Server empty{[](const std::string& head, const std::string&) {
    return Reply{absl::StrCat("HTTP/1.1 ",
                              head.starts_with("GET /missing") ? "404" : "200",
                              " \r\nConnection: close\r\n\r\n"),
                 true};
  }};
  response = Fetch({.url = empty.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "");
  response = Fetch({.url = empty.Url("/missing")}, Fast());
  EXPECT_EQ(response.status, 404) << response.error;

  Server cut{[](const std::string& head, const std::string&) {
    return Reply{absl::StrCat("HTTP/1.1 200 OK\r\n",
                              head.starts_with("GET /chunked")
                                ? "Transfer-Encoding: chunked"
                                : "Content-Length: 5",
                              "\r\n\r\n"),
                 true};
  }};
  for (const auto* path : {"/", "/chunked"}) {
    response = Fetch({.url = cut.Url(path)}, Fast());
    EXPECT_EQ(response.status, 0) << path;
    EXPECT_TRUE(response.error.starts_with("Connection closed before the end"))
      << response.error;
  }
}

std::string ReadAll(std::string_view url, size_t buffer,
                    const Options& options) {
  const Request request{.url = url};
  BodyReader reader{request, options};
  std::string body;
  if (!reader.Open()) {
    ADD_FAILURE() << reader.Finish().error;
    return body;
  }
  std::string piece(buffer, '\0');
  for (ptrdiff_t got; (got = reader.Read(piece)) > 0;) {
    body.append(piece.data(), static_cast<size_t>(got));
  }
  const auto result = reader.Finish();
  EXPECT_TRUE(result.error.empty()) << result.error;
  return body;
}

TEST(HttpClientTest, ReadsChunkedAndCloseDelimitedBodiesSplitAnywhere) {
  const std::string expected = "abcdefghijklmnopqrstuvwxyz0123";
  const std::string chunked =
    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    "1\r\na\r\n"
    "1a;name=value\r\nbcdefghijklmnopqrstuvwxyz0\r\n"
    "3\r\n123\r\n"
    "0\r\nX-Trailer: done\r\n\r\n";
  const std::string closing =
    absl::StrCat("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n", expected);
  const auto options = Fast();
  for (const auto& [response, close] :
       {std::pair{chunked, false}, std::pair{closing, true}}) {
    Server server{[&](const std::string& head, const std::string&) {
      size_t piece = 0;
      EXPECT_TRUE(
        absl::SimpleAtoi(head.substr(5, head.find(' ', 5) - 5), &piece));
      return Reply{.bytes = response,
                   .close = close,
                   .piece = piece,
                   .gap = std::chrono::milliseconds{1}};
    }};
    for (size_t piece = 1; piece <= response.size(); ++piece) {
      const auto url = server.Url(absl::StrCat("/", piece));
      const auto fetched = Fetch({.url = url}, options);
      ASSERT_EQ(fetched.status, 200) << fetched.error;
      EXPECT_EQ(fetched.body, expected) << piece;
      for (const size_t buffer : {1, 64}) {
        EXPECT_EQ(ReadAll(url, buffer, options), expected)
          << piece << " " << buffer;
      }
    }
  }

  Server cut{[](const std::string&, const std::string&) {
    return Reply{
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhel", true};
  }};
  auto once = Fast();
  once.retries = 0;
  const auto failed = Fetch({.url = cut.Url("/")}, once);
  EXPECT_EQ(failed.status, 0);
  EXPECT_EQ(failed.error, "Connection closed before the end of the body");
}

TEST(HttpClientTest, StreamsALargeChunkedBody) {
  std::string body(64 << 20, '\0');
  for (size_t i = 0; i < body.size(); ++i) {
    body[i] = static_cast<char>('a' + i % 23);
  }
  std::string response =
    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
  constexpr size_t kChunks[] = {1 << 20, 4096, 3 << 20, 17, 65536, 1};
  for (size_t at = 0, i = 0; at < body.size(); ++i) {
    const auto size =
      std::min(kChunks[i % std::size(kChunks)], body.size() - at);
    absl::StrAppend(&response, absl::Hex(size), "\r\n",
                    std::string_view{body}.substr(at, size), "\r\n");
    at += size;
  }
  response += "0\r\n\r\n";
  const Certificate certificate;
  for (const auto* tls :
       {static_cast<const Certificate*>(nullptr), &certificate}) {
    Server server{
      [&](const std::string&, const std::string&) { return Reply{response}; },
      tls};
    auto options = Fast();
    options.ca_file = certificate.path;
    const auto url = server.Url("/");
    const auto fetched = Fetch({.url = url}, options);
    ASSERT_EQ(fetched.status, 200) << fetched.error;
    EXPECT_TRUE(fetched.body == body);
    EXPECT_TRUE(ReadAll(url, 4 << 20, options) == body);
  }
}

TEST(HttpClientTest, HeadHasNoBodyAndPostSendsOne) {
  Server server{[](const std::string& head, const std::string& body) {
    if (head.starts_with("HEAD ")) {
      return Reply{"HTTP/1.1 200 OK\r\nContent-Length: 1234\r\n\r\n"};
    }
    return Reply{Ok(absl::StrCat(head.substr(0, head.find(' ')), ":", body))};
  }};
  auto response =
    Fetch({.method = Method::Head, .url = server.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.Find("Content-Length"), "1234");
  EXPECT_TRUE(response.body.empty());

  const std::string first = "abc";
  const std::string second = "defg";
  const std::span<const char> pieces[] = {{first.data(), first.size()},
                                          {second.data(), second.size()}};
  response = Fetch(
    {.method = Method::Post, .url = server.Url("/"), .body = pieces}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "POST:abcdefg");
  EXPECT_EQ(server.Accepted(), 1);
}

TEST(HttpClientTest, FollowsRedirectsAndRetriesThrottling) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("GET /old ")) {
      return Reply{
        "HTTP/1.1 302 Found\r\nLocation: /new\r\nContent-Length: 0\r\n\r\n"};
    }
    if (calls++ < 2) {
      return Reply{"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n"};
    }
    return Reply{Ok("moved")};
  }};
  auto response = Fetch({.url = server.Url("/old")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "moved");
  EXPECT_EQ(calls.load(), 3);
}

TEST(HttpClientTest, ReportsTheLastStatusWhenRetriesRunOut) {
  Server server{[](const std::string&, const std::string&) {
    return Reply{"HTTP/1.1 500 Broken\r\nContent-Length: 4\r\n\r\noops"};
  }};
  auto options = Fast();
  options.retries = 2;
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 500);
  EXPECT_EQ(response.body, "oops");
  EXPECT_EQ(server.Requests(), 3);
}

TEST(HttpClientTest, TimesOutAndFailsToConnect) {
  Server server{
    [](const std::string&, const std::string&) { return Reply{.hang = true}; }};
  auto options = Fast();
  options.retries = 0;
  options.timeout = std::chrono::milliseconds{200};
  const auto start = Clock::now();
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 0);
  EXPECT_EQ(response.error, "Timeout was reached");
  EXPECT_LT(Clock::now() - start, std::chrono::seconds{5});

  const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address));
  socklen_t size = sizeof(address);
  ::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size);
  ::close(listener);
  Result result;
  struct Sink {
    bool OnHead(const Head&) { return true; }
    std::span<char> Body(uint64_t) { return buffer; }
    void Commit(size_t) {}
    char buffer[16];
  } sink;
  const auto url =
    absl::StrCat("http://127.0.0.1:", ntohs(address.sin_port), "/");
  result = Send({.url = url}, options, sink);
  EXPECT_EQ(result.status, 0);
  EXPECT_TRUE(result.unsent);
  EXPECT_TRUE(absl::StartsWith(result.error, "Failed to connect"))
    << result.error;
}

TEST(HttpClientTest, ReadsBodiesAsTheyArrive) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.starts_with("POST /chunked ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"};
    }
    if (head.starts_with("POST /empty ")) {
      return Reply{"HTTP/1.1 204 No Content\r\n\r\n"};
    }
    if (head.starts_with("POST /cut ")) {
      return Reply{"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort", true};
    }
    if (head.starts_with("POST /late ")) {
      std::this_thread::sleep_for(std::chrono::milliseconds{300});
    }
    return Reply{Ok("hello world")};
  }};
  const auto read = [&](std::string_view path, const Options& options) {
    const auto url = server.Url(path);
    const Request request{.method = Method::Post, .url = url};
    BodyReader reader{request, options};
    std::string body;
    if (!reader.Open()) {
      return std::pair{body, reader.Finish()};
    }
    EXPECT_NE(reader.GetHead().status, 0);
    char piece[3];
    for (ptrdiff_t got; (got = reader.Read(piece)) > 0;) {
      body.append(piece, static_cast<size_t>(got));
    }
    EXPECT_LE(reader.Read(piece), 0);
    return std::pair{body, reader.Finish()};
  };
  for (const auto* path : {"/length", "/chunked", "/empty"}) {
    const auto [body, result] = read(path, Fast());
    EXPECT_EQ(body, std::string_view{path} == "/empty" ? "" : "hello world");
    EXPECT_TRUE(result.error.empty()) << result.error;
  }
  EXPECT_EQ(server.Accepted(), 1);

  const auto [cut, failed] = read("/cut", Fast());
  EXPECT_EQ(cut, "short");
  EXPECT_EQ(failed.error, "Connection closed before the end of the body");

  auto options = Fast();
  options.retries = 0;
  options.timeout = std::chrono::milliseconds{100};
  EXPECT_EQ(read("/late", options).second.error, "Timeout was reached");
  options.timeout = std::chrono::milliseconds{0};
  options.connect_timeout = std::chrono::milliseconds{0};
  EXPECT_EQ(read("/late", options).first, "hello world");
}

TEST(HttpClientTest, ReadsALargeBodyThatTricklesInWithGaps) {
  std::string body(300000, 'x');
  for (size_t i = 0; i < body.size(); i += 4096) {
    body[i] = static_cast<char>('a' + i / 4096 % 26);
  }
  Server server{[&](const std::string&, const std::string&) {
    return Reply{
      .bytes = Ok(body), .piece = 16384, .gap = std::chrono::milliseconds{15}};
  }};
  const auto url = server.Url("/");
  auto response = Fetch({.url = url, .expected_bytes = body.size()}, Fast());
  EXPECT_EQ(response.status, 200);
  EXPECT_TRUE(response.error.empty()) << response.error;
  EXPECT_EQ(response.body, body);
}

TEST(HttpClientTest, KeepsReadingWhileEveryGapIsShorterThanTheTimeout) {
  const std::string body(65536, 'x');
  Server server{[&](const std::string&, const std::string&) {
    return Reply{
      .bytes = Ok(body), .piece = 8192, .gap = std::chrono::milliseconds{100}};
  }};
  auto options = Fast();
  options.timeout = std::chrono::milliseconds{300};
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 200);
  EXPECT_TRUE(response.error.empty()) << response.error;
  EXPECT_EQ(response.body, body);
}

TEST(HttpClientTest, FailsByItsDeadlineWhenTheServerStopsShort) {
  Server server{[](const std::string&, const std::string&) {
    return Reply{
      .bytes = absl::StrCat("HTTP/1.1 200 OK\r\nContent-Length: 300000\r\n\r\n",
                            std::string(100000, 'x')),
      .hold = true};
  }};
  auto options = Fast();
  options.retries = 0;
  options.timeout = std::chrono::milliseconds{300};
  const auto url = server.Url("/");
  const auto start = Clock::now();
  auto response = Fetch({.url = url, .expected_bytes = 300000}, options);
  EXPECT_EQ(response.error, "Timeout was reached");
  EXPECT_LT(Clock::now() - start, std::chrono::seconds{5});
}

TEST(HttpClientTest, ReconnectsWhenThePooledConnectionDied) {
  Server server{[](const std::string&, const std::string&) {
    return Reply{Ok("once"), true};
  }};
  for (int i = 0; i < 3; ++i) {
    auto response = Fetch({.url = server.Url("/")}, Fast());
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(response.body, "once");
  }
  EXPECT_EQ(server.Requests(), 3);
}

TEST(HttpClientTest, VerifiesCertificatesAndStreamsLargeBodies) {
  Certificate certificate;
  std::string large(8 << 20, '\0');
  for (size_t i = 0; i < large.size(); ++i) {
    large[i] = static_cast<char>('a' + i % 26);
  }
  Server server{
    [&](const std::string&, const std::string&) { return Reply{Ok(large)}; },
    &certificate};
  auto options = Fast();
  options.retries = 0;
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 0);
  EXPECT_TRUE(absl::StartsWith(response.error, "SSL certificate problem"))
    << response.error;

  options.ca_file = certificate.path;
  response = Fetch({.url = server.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == large);

  options.ca_file.clear();
  options.verify = false;
  response = Fetch({.url = server.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == large);

  Server plain{
    [&](const std::string&, const std::string&) { return Reply{Ok(large)}; }};
  response = Fetch({.url = plain.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == large);
}

TEST(HttpClientTest, ANewConnectionResumesTheTlsSession) {
  Certificate certificate;
  Server server{
    [](const std::string&, const std::string&) { return Reply{Ok("x")}; },
    &certificate};
  auto options = Fast();
  options.retries = 0;
  options.keep_alive = false;
  options.ca_file = certificate.path;
  for (const int resumed : {0, 1}) {
    const auto response = Fetch({.url = server.Url("/")}, options);
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(server.Accepted(), resumed + 1);
    EXPECT_EQ(server.Resumed(), resumed);
  }
}

TEST(HttpClientTest, ReadsATlsBodyWhoseRecordsArriveInParts) {
  Certificate certificate;
  std::string body(40000, '\0');
  for (size_t i = 0; i < body.size(); ++i) {
    body[i] = static_cast<char>('a' + i % 26);
  }
  Server server{[&](const std::string&, const std::string&) {
                  return Reply{.bytes = Ok(body),
                               .gap = std::chrono::milliseconds{20},
                               .cipher_piece = 10000};
                },
                &certificate};
  auto options = Fast();
  options.retries = 0;
  options.ca_file = certificate.path;
  auto response = Fetch({.url = server.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == body);
}

TEST(HttpClientTest, SendsALargeBodyOverTls) {
  Certificate certificate;
  std::string large(32 << 20, '\0');
  for (size_t i = 0; i < large.size(); ++i) {
    large[i] = static_cast<char>('a' + i % 23);
  }
  Server server{[&](const std::string&, const std::string& body) {
                  return Reply{Ok(body == large ? "same" : "different")};
                },
                &certificate};
  auto options = Fast();
  options.retries = 0;
  options.ca_file = certificate.path;
  const std::span<const char> pieces[] = {
    std::span{large}.first(large.size() / 3),
    std::span{large}.subspan(large.size() / 3)};
  auto response = Fetch(
    {.method = Method::Put, .url = server.Url("/"), .body = pieces}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "same");
}

TEST(HttpClientTest, ReadsOptionsFromSettings) {
  static constexpr std::string_view kSettings[] = {
    "http_timeout = 7",
    "http_connect_timeout_ms = 900",
    "http_retries = 5",
    "http_retry_wait_ms = 11",
    "http_retry_backoff = 2",
    "http_keep_alive = false",
    "enable_curl_server_cert_verification = false",
    "ca_cert_file = '/nowhere.pem'",
    "http_proxy = 'http://proxy.local:3128'",
    "http_proxy_username = 'user'",
    "http_proxy_password = 'secret'",
    "extra_http_headers = MAP {'X-One': '1'}"};
  auto connection = std::make_unique<duckdb::Connection>();
  for (auto setting : kSettings) {
    auto result = connection->Query(absl::StrCat("SET ", setting));
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }
  duckdb::ClientContextFileOpener opener{*connection->context};
  auto options = ReadOptions(&opener);
  for (auto setting : kSettings) {
    auto result = connection->Query(
      absl::StrCat("RESET ", setting.substr(0, setting.find(' '))));
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }
  EXPECT_EQ(options.timeout, std::chrono::seconds{7});
  EXPECT_EQ(options.connect_timeout, std::chrono::milliseconds{900});
  EXPECT_EQ(options.retries, 5);
  EXPECT_EQ(options.retry_wait, std::chrono::milliseconds{11});
  EXPECT_EQ(options.retry_backoff, 2);
  EXPECT_FALSE(options.keep_alive);
  EXPECT_FALSE(options.verify);
  EXPECT_EQ(options.ca_file, "/nowhere.pem");
  EXPECT_EQ(options.proxy.host, "proxy.local");
  EXPECT_EQ(options.proxy.port, 3128);
  EXPECT_EQ(options.proxy.username, "user");
  EXPECT_EQ(options.proxy.password, "secret");
  ASSERT_EQ(options.extra_headers.size(), 1);
  EXPECT_EQ(options.extra_headers[0].first, "X-One");
  EXPECT_FALSE(options.user_agent.empty());
  EXPECT_NE(options.logger, nullptr);

  Server server{[](const std::string& head, const std::string&) {
    return Reply{Ok(head)};
  }};
  options = Fast();
  options.extra_headers = {
    {"Accept", "text/csv"}, {"X-One", "1"}, {"X-Two", ""}};
  const Header own[] = {{"X-Two", "mine"}};
  auto response = Fetch({.url = server.Url("/"), .headers = own}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(absl::StrContains(response.body, "\r\nAccept: text/csv\r\n"));
  EXPECT_FALSE(absl::StrContains(response.body, "*/*"));
  EXPECT_TRUE(absl::StrContains(response.body, "\r\nX-One: 1\r\n"));
  EXPECT_TRUE(absl::StrContains(response.body, "\r\nX-Two: mine\r\n"));
  EXPECT_FALSE(absl::StrContains(response.body, "X-Two:\r\n"));
}

TEST(HttpClientTest, TakesLimitsLongerThanTheClock) {
  duckdb::Connection connection;
  for (const std::string_view setting :
       {"http_timeout", "http_connect_timeout_ms", "http_retry_wait_ms"}) {
    const auto result = connection.Query(
      absl::StrCat("SET ", setting, " = 18446744073709551615"));
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }
  duckdb::ClientContextFileOpener opener{*connection.context};
  const auto options = ReadOptions(&opener);
  static constexpr std::chrono::hours kYear{365 * 24};
  EXPECT_GT(options.timeout, kYear);
  EXPECT_GT(options.connect_timeout, kYear);
  EXPECT_GT(options.retry_wait, kYear);

  Server server{
    [](const std::string&, const std::string&) { return Reply{Ok("hello")}; }};
  const auto response = Fetch({.url = server.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "hello");
}

TEST(HttpClientTest, LogsTheUserAgentItSends) {
  Server server{[](const std::string& head, const std::string&) {
    return Reply{Ok(head)};
  }};
  duckdb::Connection connection;
  ASSERT_FALSE(
    connection.Query("CALL enable_logging('HTTP', storage := 'memory')")
      ->HasError());
  auto options = Fast();
  options.logger = connection.context->logger;
  auto response = Fetch({.url = server.Url("/none")}, options);
  EXPECT_FALSE(absl::StrContains(response.body, "User-Agent"));
  options.extra_headers = {{"user-agent", ""}};
  response = Fetch({.url = server.Url("/empty")}, options);
  EXPECT_TRUE(absl::StrContains(response.body, "\r\nUser-Agent:\r\n"));
  const auto logged = connection.Query(
    "SELECT list(request.headers['User-Agent'] ORDER BY request.url) "
    "FROM sdb_logs_parsed('HTTP')");
  connection.Query("CALL disable_logging()");
  connection.Query("SET GLOBAL logging_storage = 'stdout'");
  ASSERT_FALSE(logged->HasError()) << logged->GetError();
  EXPECT_EQ(logged->Fetch()->GetValue(0, 0).ToString(), "['', NULL]");
}

TEST(HttpClientTest, KeepsCredentialsOnlyWithinTheOrigin) {
  std::mutex mutex;
  std::string away;
  Server other{[&](const std::string& head, const std::string&) {
    std::lock_guard lock{mutex};
    away = head;
    return Reply{Ok("away")};
  }};
  std::string near;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("GET /near ")) {
      return Reply{
        "HTTP/1.1 307 Moved\r\nLocation: /there\r\nContent-Length: 0\r\n\r\n"};
    }
    if (head.starts_with("GET /far ")) {
      return Reply{absl::StrCat(
        "HTTP/1.1 302 Found\r\nLocation: ", other.Url("/elsewhere"),
        "\r\nContent-Length: 0\r\n\r\n")};
    }
    std::lock_guard lock{mutex};
    near = head;
    return Reply{Ok("near")};
  }};
  auto options = Fast();
  options.bearer_token = "token";
  options.extra_headers = {{"Cookie", "jar"}, {"X-Extra", "kept"}};
  const Header headers[] = {{"X-Own", "kept"}};
  auto response =
    Fetch({.url = server.Url("/near"), .headers = headers}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "near");
  EXPECT_TRUE(absl::StrContains(near, "\r\nAuthorization: Bearer token\r\n"));
  EXPECT_TRUE(absl::StrContains(near, "\r\nCookie: jar\r\n"));

  const Header signed_headers[] = {{"Authorization", "AWS4-HMAC-SHA256 x"},
                                   {"Host", "bucket.example"},
                                   {"X-Own", "kept"}};
  response =
    Fetch({.url = server.Url("/far"), .headers = signed_headers}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "away");
  EXPECT_FALSE(absl::StrContains(away, "Authorization"));
  EXPECT_FALSE(absl::StrContains(away, "Cookie"));
  EXPECT_FALSE(absl::StrContains(away, "bucket.example"));
  EXPECT_TRUE(absl::StrContains(away, "\r\nX-Own: kept\r\n"));
  EXPECT_TRUE(absl::StrContains(away, "\r\nX-Extra: kept\r\n"));
  EXPECT_TRUE(absl::StrContains(
    away, absl::StrCat("\r\nHost: ", other.Url("").substr(7), "\r\n")));
}

}  // namespace
}  // namespace irs::http
