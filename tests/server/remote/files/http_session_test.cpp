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
#include <atomic>
#include <chrono>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/network/http/client.hpp"
#include "server/remote/files/http_file_system.hpp"
#include "server/session/connection.hpp"
#include "server/session/file_opener.hpp"
#include "tests/server/remote/files/remote_file_test_helpers.hpp"

namespace irs::httpfs::tests {
namespace {

using http::Method;
using http::test::Reply;
using http::test::Server;

TEST(HttpSessionTest,
     follow_up_after_error_and_upload_does_not_inherit_credentials_or_body) {
  Server server{[](const std::string& head, const std::string& body) {
    if (head.starts_with("PUT ")) {
      EXPECT_EQ(body, "payload");
      EXPECT_TRUE(head.contains("Authorization: Bearer first\r\n"));
      EXPECT_TRUE(head.contains("Content-Type: text/custom\r\n"));
      return Respond("400 Bad Request", "rejected");
    }
    EXPECT_TRUE(body.empty());
    EXPECT_FALSE(head.contains("first"));
    EXPECT_FALSE(head.contains("Content-Type:"));
    EXPECT_FALSE(head.contains("Content-Length:"));
    if (head.starts_with("HEAD ")) {
      EXPECT_FALSE(head.contains("Authorization:"));
      return Respond("200 OK", "");
    }
    EXPECT_TRUE(head.contains("Authorization: Bearer second\r\n"));
    return Respond("200 OK", "next");
  }};
  http::Stats stats;
  const auto url = server.Url("/same");
  http::Options options{.retries = 0, .bearer_token = "first", .stats = &stats};
  const std::span<const char> payload[] = {{"payload", 7}};
  const http::Header headers[] = {{"Content-Type", "text/custom"}};
  const auto rejected = http::Fetch(
    {.method = Method::Put, .url = url, .headers = headers, .body = payload},
    options);
  EXPECT_EQ(rejected.status, 400);
  EXPECT_EQ(rejected.body, "rejected");
  options.bearer_token.clear();
  EXPECT_EQ(http::Fetch({.method = Method::Head, .url = url}, options).status,
            200);
  options.bearer_token = "second";
  EXPECT_EQ(http::Fetch({.url = url}, options).body, "next");
  EXPECT_EQ(server.Accepted(), 1);
  for (auto method : {Method::Put, Method::Head, Method::Get}) {
    EXPECT_EQ(stats.requests[static_cast<size_t>(method)], 1);
  }
  EXPECT_GT(stats.bytes_sent, 7);
  EXPECT_GT(stats.bytes_received, 12);
}

TEST(HttpSessionTest,
     redirect_keeps_only_final_headers_including_repeated_and_empty_fields) {
  Server server{[](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.contains("X-Empty:\r\n")) << head;
    if (head.starts_with("GET /first ")) {
      return Respond(
        "302 Found", "",
        "Location: /last\r\nX-Old: hidden\r\nX-Value: initial\r\n");
    }
    return Respond("200 OK", "result",
                   "X-Blank:\r\nX-Value: one\r\nX-Value: two\r\n");
  }};
  const http::Header headers[] = {{"X-Empty", ""}};
  const auto response =
    http::Fetch({.url = server.Url("/first"), .headers = headers}, {});
  ASSERT_EQ(response.status, 200);
  EXPECT_EQ(response.body, "result");
  EXPECT_EQ(response.Find("X-Blank"), "");
  EXPECT_FALSE(response.Find("X-Old"));
  std::vector<std::string> values;
  for (const auto& [name, value] : response.headers) {
    if (name == "X-Value") {
      values.push_back(value);
    }
  }
  EXPECT_EQ(values, (std::vector<std::string>{"one", "two"}));
}

TEST(HttpSessionTest, request_headers_override_configured_headers_once) {
  Server server{[](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.contains("User-Agent: call-agent\r\n"));
    EXPECT_TRUE(head.contains("Range: bytes=0-1\r\n"));
    EXPECT_TRUE(head.contains("If-Match: \"id\"\r\n"));
    EXPECT_TRUE(head.contains("X-Original: original\r\n"));
    EXPECT_FALSE(head.contains("configured"));
    EXPECT_EQ(head.find("X-Original:"), head.rfind("X-Original:"));
    return Respond("206 Partial Content", "ok");
  }};
  const auto url = server.Url("/call");
  http::Options options{.user_agent = "configured",
                        .extra_headers = {{"range", "configured"},
                                          {"If-Match", "configured"},
                                          {"X-Original", "original"}}};
  HttpStore store{url, url, options};
  options.extra_headers.back().second = "changed";
  Call call;
  call.headers.Set("User-Agent", "call-agent");
  call.headers.Set("Range", "bytes=0-1");
  store.Select(call,
               {.condition = Condition::ETag, .condition_value = "\"id\""});
  Failure failure;
  std::string body;
  ASSERT_TRUE(store.Execute(call, body, failure)) << failure.error;
  EXPECT_EQ(body, "ok");
  EXPECT_EQ(store.Options().extra_headers.back().second, "original");
}

TEST(HttpSessionTest, failed_transport_discards_the_connection) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string&, const std::string&) {
    if (++calls == 1) {
      return Reply{"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nshort", true};
    }
    return Respond("200 OK", "complete");
  }};
  const auto url = server.Url("/file");
  http::Options options{.retries = 0};
  EXPECT_FALSE(http::Fetch({.url = url}, options).Success());
  EXPECT_EQ(http::Fetch({.url = url}, options).body, "complete");
  EXPECT_EQ(server.Accepted(), 2);
}

TEST(HttpSessionTest, s3_transport_and_status_failures_share_a_budget) {
  for (int retries : {1, 2}) {
    std::atomic<int> calls = 0;
    Server server{[&](const std::string& head, const std::string&) {
      EXPECT_TRUE(head.starts_with("DELETE "));
      switch (calls++) {
        case 0:
          return Respond("400 Bad Request",
                         "<Error><Code>RequestTimeout</Code></Error>",
                         "Connection: close\r\n");
        case 1:
          return Reply{.close = true};
        default:
          return Respond("204 No Content", "");
      }
    }};
    auto store = LocalStore(server, retries);
    if (retries == 1) {
      EXPECT_THROW(store->Delete("key"), duckdb::IOException);
    } else {
      EXPECT_NO_THROW(store->Delete("key"));
    }
    EXPECT_EQ(server.Requests(), retries + 1);
  }
}

TEST(HttpSessionTest, cache_validation_file_option_precedes_session_setting) {
  Server server{[](const std::string&, const std::string&) {
    return Reply{
      "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nCache-Control: "
      "no-store\r\nVary: *\r\n\r\n"};
  }};
  duckdb::Connection connection;
  const auto execute = [&](std::string_view sql) {
    auto result = connection.Query(sql);
    result->Complete();
    result->ThrowIfError();
  };
  HttpFileSystem fs;
  sdb::ConnectionFileOpener opener{*connection.context};
  const auto flags = duckdb::FileFlags::FILE_FLAGS_READ |
                     duckdb::FileFlags::FILE_FLAGS_DIRECT_IO;
  duckdb::OpenFileInfo file{server.Url("/cached")};
  file.extended_info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
  auto& options = file.extended_info->options;
  connection.context->RunFunctionInTransaction([&] {
    options["validate_external_file_cache"] = duckdb::Value{};
    EXPECT_THROW(fs.OpenRemote(file, flags, &opener),
                 duckdb::InvalidInputException);
    EXPECT_EQ(server.Requests(), 0);
    options["validate_external_file_cache"] = duckdb::Value::BOOLEAN(false);
    EXPECT_TRUE(fs.OpenRemote(file, flags, &opener)->Reusable());
  });
  execute("SET validate_external_file_cache = 'NO_VALIDATION'");
  connection.context->RunFunctionInTransaction([&] {
    options.clear();
    EXPECT_TRUE(fs.OpenRemote(file, flags, &opener)->Reusable());
    options["validate_external_file_cache"] = duckdb::Value::BOOLEAN(true);
    duckdb::OpenFileInfo forced{server.Url("/validate")};
    forced.extended_info = file.extended_info;
    EXPECT_FALSE(fs.OpenRemote(forced, flags, &opener)->Reusable());
  });
  execute("RESET validate_external_file_cache");
}

}  // namespace
}  // namespace irs::httpfs::tests
