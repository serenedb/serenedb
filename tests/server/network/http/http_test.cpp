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

#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <yaclib/async/future.hpp>
#include <yaclib/async/make.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/make.hpp>

#include "iresearch/utils/error/errcodes.hpp"
#include "server/network/http/common.hpp"
#include "server/network/http/handler.hpp"
#include "server/network/http/status_code.hpp"
#include "tests/server/network/http/server_harness.hpp"

using namespace sdb;
using test::HttpServerHarness;

namespace {

// Fixed-response handler: writes a constant JSON body, no DB. Keeps these
// transport tests self-contained -- the real root/health/ping handlers (and
// their content) are covered by the ES driver suite; here we only exercise the
// HTTP wire (status line, keep-alive, pipelining, HEAD, chunked bodies).
class FixedHandler final : public network::HttpHandler {
 public:
  explicit FixedHandler(std::string body) : _body{std::move(body)} {}

  yaclib::Task<> Handle(network::RequestContext&, const network::HttpRequest&,
                        network::http::HttpResponseWriter& writer) override {
    writer.Json(network::http::HttpStatus::Ok, _body);
    return yaclib::MakeTask();
  }

 private:
  std::string _body;
};

class EchoHandler final : public network::HttpHandler {
 public:
  yaclib::Task<> Handle(network::RequestContext&,
                        const network::HttpRequest& request,
                        network::http::HttpResponseWriter& writer) override {
    std::string body;
    for (const auto buffer : request.body) {
      body.append(reinterpret_cast<const char*>(buffer.data()), buffer.size());
    }
    writer.Json(network::http::HttpStatus::Ok, body);
    return yaclib::MakeTask();
  }
};

class StreamedHandler final : public network::HttpHandler {
 public:
  yaclib::Task<> Handle(network::RequestContext&, const network::HttpRequest&,
                        network::http::HttpResponseWriter& writer) override {
    writer.WriteHead(network::http::HttpStatus::Ok, "text/plain", 5);
    writer.Write("hello");
    writer.Finish();
    return yaclib::MakeTask();
  }
};

class ChunkedHandler final : public network::HttpHandler {
 public:
  yaclib::Task<> Handle(network::RequestContext&, const network::HttpRequest&,
                        network::http::HttpResponseWriter& writer) override {
    writer.WriteHeadChunked(network::http::HttpStatus::Ok, "text/plain");
    writer.Write("hello");
    writer.Finish();
    return yaclib::MakeTask();
  }
};

void RegisterFixtures(network::HttpRouter& router) {
  static constexpr std::string_view kRoot =
    R"({"name":"serenedb","tagline":"You Know, for Search"})";
  router.Add(network::HttpMethod::Get, "/",
             std::make_unique<FixedHandler>(std::string{kRoot}));
  router.Add(network::HttpMethod::Head, "/",
             std::make_unique<FixedHandler>(std::string{kRoot}));
  router.Add(network::HttpMethod::Get, "/_cluster/health",
             std::make_unique<FixedHandler>(R"({"status":"green"})"));
  router.Add(network::HttpMethod::Get, "/ping",
             std::make_unique<FixedHandler>(R"({"status":"ok"})"));
}

std::string Roundtrip(const asio_ns::ip::tcp::endpoint& server,
                      std::string_view request) {
  asio_ns::io_context io;
  asio_ns::ip::tcp::socket socket{io};
  socket.connect(server);
  asio_ns::write(socket, asio_ns::buffer(request.data(), request.size()));

  std::string response;
  std::array<char, 4096> chunk;
  asio_ns::error_code ec;
  for (;;) {
    const size_t n = socket.read_some(asio_ns::buffer(chunk), ec);
    response.append(chunk.data(), n);
    if (ec) {
      break;
    }
  }
  return response;
}

}  // namespace

TEST(NetworkHttp, RootHealthAndPing) {
  network::HttpRouter router;
  RegisterFixtures(router);
  HttpServerHarness harness{router};
  const auto server = harness.server;

  const std::string root =
    Roundtrip(server, "GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
  EXPECT_NE(root.find("HTTP/1.1 200"), std::string::npos);
  EXPECT_NE(root.find("serenedb"), std::string::npos);
  EXPECT_NE(root.find("You Know, for Search"), std::string::npos);

  const std::string health = Roundtrip(
    server,
    "GET /_cluster/health HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
  EXPECT_NE(health.find("HTTP/1.1 200"), std::string::npos);
  EXPECT_NE(health.find(R"("status":"green")"), std::string::npos);

  const std::string ping = Roundtrip(
    server, "GET /ping HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
  EXPECT_NE(ping.find("HTTP/1.1 200"), std::string::npos);

  const std::string missing = Roundtrip(
    server, "GET /nope HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
  EXPECT_NE(missing.find("HTTP/1.1 404"), std::string::npos);
}

TEST(NetworkHttp, KeepAlivePipelining) {
  network::HttpRouter router;
  RegisterFixtures(router);
  HttpServerHarness harness{router};
  const auto server = harness.server;

  asio_ns::io_context io;
  asio_ns::ip::tcp::socket socket{io};
  socket.connect(server);

  size_t responses = 0;
  std::string buffer;
  std::array<char, 4096> chunk;
  asio_ns::error_code ec;
  const std::string_view pipelined =
    "GET /ping HTTP/1.1\r\nHost: t\r\n\r\n"
    "GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n";
  asio_ns::write(socket, asio_ns::buffer(pipelined.data(), pipelined.size()));
  for (;;) {
    const size_t n = socket.read_some(asio_ns::buffer(chunk), ec);
    buffer.append(chunk.data(), n);
    if (ec) {
      break;
    }
  }
  size_t pos = 0;
  while ((pos = buffer.find("HTTP/1.1 200", pos)) != std::string::npos) {
    ++responses;
    pos += 1;
  }
  EXPECT_EQ(responses, 2u);
}

TEST(NetworkHttp, HeadHasNoBody) {
  network::HttpRouter router;
  RegisterFixtures(router);
  HttpServerHarness harness{router};

  const std::string head = Roundtrip(
    harness.server, "HEAD / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
  const auto separator = head.find("\r\n\r\n");
  ASSERT_NE(separator, std::string::npos);
  EXPECT_EQ(head.substr(separator + 4), "");
}

TEST(NetworkHttp, BodyEcho) {
  network::HttpRouter router;
  router.Add(network::HttpMethod::Post, "/echo",
             std::make_unique<EchoHandler>());
  HttpServerHarness harness{router};
  const auto server = harness.server;

  const std::string content_length =
    Roundtrip(server,
              "POST /echo HTTP/1.1\r\nHost: t\r\nContent-Length: 11\r\n"
              "Connection: close\r\n\r\nhello world");
  EXPECT_NE(content_length.find("\r\n\r\nhello world"), std::string::npos);

  const std::string chunked = Roundtrip(
    server,
    "POST /echo HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n"
    "Connection: close\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n");
  EXPECT_NE(chunked.find("\r\n\r\nhello world"), std::string::npos);
}

TEST(NetworkHttp, PipelinedBehindBodiesAndExpectations) {
  network::HttpRouter router;
  RegisterFixtures(router);
  router.Add(network::HttpMethod::Post, "/echo",
             std::make_unique<EchoHandler>());
  HttpServerHarness harness{router};

  const std::string responses = Roundtrip(
    harness.server,
    "POST /echo HTTP/1.1\r\nHost: t\r\nContent-Length: 3\r\n\r\nabc"
    "POST /echo HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
    "2\r\nde\r\n0\r\n\r\n"
    "GET /ping HTTP/1.1\r\nHost: t\r\n\r\n"
    "POST /echo HTTP/1.1\r\nHost: t\r\nContent-Length: 2\r\n"
    "Expect: 100-continue\r\n\r\nfg"
    "POST /echo HTTP/1.1\r\nHost: t\r\nContent-Length: 2\r\n"
    "Expect: something\r\n\r\nhi"
    "GET /ping HTTP/1.1\r\nHost: t\r\n\r\n");
  size_t pos = 0;
  for (const std::string_view expected :
       {"HTTP/1.1 200", "\r\n\r\nabc", "HTTP/1.1 200", "\r\n\r\nde",
        "HTTP/1.1 200", R"("status":"ok")", "HTTP/1.1 100 Continue",
        "HTTP/1.1 200", "\r\n\r\nfg", "HTTP/1.1 417"}) {
    pos = responses.find(expected, pos);
    ASSERT_NE(pos, std::string::npos) << expected << " in " << responses;
    pos += expected.size();
  }
  EXPECT_EQ(responses.find("HTTP/1.1", pos), std::string::npos) << responses;
}

TEST(NetworkHttp, ResponsesWithoutExtraHeaders) {
  network::HttpRouter router;
  RegisterFixtures(router);
  router.Add(network::HttpMethod::Get, "/streamed",
             std::make_unique<StreamedHandler>());
  router.Add(network::HttpMethod::Get, "/chunked",
             std::make_unique<ChunkedHandler>());
  HttpServerHarness harness{router};

  const auto body_of = [&](std::string_view path) {
    const std::string response = Roundtrip(
      harness.server, std::string{"GET "} + std::string{path} +
                        " HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
    EXPECT_TRUE(response.starts_with("HTTP/1.1 200")) << response;
    const auto separator = response.find("\r\n\r\n");
    return separator == std::string::npos ? std::string{}
                                          : response.substr(separator + 4);
  };
  EXPECT_EQ(body_of("/ping"), R"({"status":"ok"})");
  EXPECT_EQ(body_of("/streamed"), "hello");
  const std::string chunked = body_of("/chunked");
  EXPECT_NE(chunked.find("\r\nhello\r\n"), std::string::npos) << chunked;
  EXPECT_TRUE(chunked.ends_with("0\r\n\r\n")) << chunked;
}

TEST(NetworkHttp, ShutdownWithOpenKeepAliveConnection) {
  network::HttpRouter router;
  RegisterFixtures(router);
  HttpServerHarness harness{router};

  asio_ns::io_context io;
  asio_ns::ip::tcp::socket socket{io};
  socket.connect(harness.server);
  const std::string_view request = "GET /ping HTTP/1.1\r\nHost: t\r\n\r\n";
  asio_ns::write(socket, asio_ns::buffer(request.data(), request.size()));
  std::array<char, 256> chunk;
  asio_ns::error_code ec;
  socket.read_some(asio_ns::buffer(chunk), ec);

  SUCCEED();
}

TEST(NetworkHttp, StatusOfASqlError) {
  using network::http::HttpStatus;
  struct Answer {
    int errcode;
    HttpStatus status;
  };
  constexpr Answer kAnswers[]{
    {ERRCODE_UNDEFINED_TABLE, HttpStatus::NotFound},
    {ERRCODE_UNIQUE_VIOLATION, HttpStatus::Conflict},
    {ERRCODE_INSUFFICIENT_PRIVILEGE, HttpStatus::Forbidden},
    {ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION, HttpStatus::Forbidden},
    {ERRCODE_TOO_MANY_CONNECTIONS, HttpStatus::TooManyRequests},
    {ERRCODE_INVALID_TEXT_REPRESENTATION, HttpStatus::BadRequest},
    {ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, HttpStatus::BadRequest},
    {ERRCODE_INVALID_DATETIME_FORMAT, HttpStatus::BadRequest},
    {ERRCODE_NOT_NULL_VIOLATION, HttpStatus::BadRequest},
    {ERRCODE_UNDEFINED_COLUMN, HttpStatus::BadRequest},
    {ERRCODE_UNDEFINED_FUNCTION, HttpStatus::BadRequest},
    {ERRCODE_FEATURE_NOT_SUPPORTED, HttpStatus::BadRequest},
    {ERRCODE_PROGRAM_LIMIT_EXCEEDED, HttpStatus::BadRequest},
    {ERRCODE_T_R_SERIALIZATION_FAILURE, HttpStatus::ServiceUnavailable},
    {ERRCODE_OUT_OF_MEMORY, HttpStatus::ServiceUnavailable},
    {ERRCODE_QUERY_CANCELED, HttpStatus::ServiceUnavailable},
    {ERRCODE_IO_ERROR, HttpStatus::ServiceUnavailable},
    {ERRCODE_CONNECTION_FAILURE, HttpStatus::ServiceUnavailable},
    {ERRCODE_INTERNAL_ERROR, HttpStatus::InternalError},
    {ERRCODE_DATA_CORRUPTED, HttpStatus::InternalError},
  };
  for (const auto& [errcode, status] : kAnswers) {
    EXPECT_EQ(status, network::http::StatusOf(errcode)) << errcode;
  }
}

TEST(NetworkHttp, SqlErrorOfAStatus) {
  constexpr std::pair<int32_t, int> kAnswers[]{
    {400, ERRCODE_FDW_ERROR},
    {401, ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION},
    {403, ERRCODE_INSUFFICIENT_PRIVILEGE},
    {404, ERRCODE_UNDEFINED_FILE},
    {408, ERRCODE_CONNECTION_FAILURE},
    {409, ERRCODE_T_R_SERIALIZATION_FAILURE},
    {412, ERRCODE_T_R_SERIALIZATION_FAILURE},
    {413, ERRCODE_PROGRAM_LIMIT_EXCEEDED},
    {429, ERRCODE_INSUFFICIENT_RESOURCES},
    {500, ERRCODE_FDW_ERROR},
    {502, ERRCODE_CONNECTION_FAILURE},
    {503, ERRCODE_INSUFFICIENT_RESOURCES},
    {504, ERRCODE_CONNECTION_FAILURE},
  };
  for (const auto& [status, errcode] : kAnswers) {
    EXPECT_EQ(errcode, duckdb::ErrcodeForHttpStatus(status)) << status;
  }
}
