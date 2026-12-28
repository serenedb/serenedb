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

#include "server/network/http/test/handlers.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <yaclib/async/make.hpp>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/make.hpp>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "server/formats/copy/file_system.hpp"
#include "server/network/http/common.hpp"
#include "server/network/http/copy_response.hpp"
#include "server/network/http/handler.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/parse_iterator.hpp"
#include "server/session/result/query_result.hpp"

namespace sdb::network::http::test {
namespace {

size_t ParseUInt(std::string_view text) {
  size_t value = 0;
  fast_float::from_chars(text.data(), text.data() + text.size(), value);
  return value;
}

class EchoHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const std::string_view content_type =
      request.Header(HttpHeader::ContentType);
    size_t length = 0;
    for (const auto buffer : request.body) {
      length += buffer.size();
    }
    writer.WriteHead(
      HttpStatus::Ok,
      content_type.empty() ? "application/octet-stream" : content_type, length);
    for (const auto buffer : request.body) {
      writer.Write(
        {reinterpret_cast<const char*>(buffer.data()), buffer.size()});
    }
    writer.Finish();
    return yaclib::MakeTask();
  }
};

class PingHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    writer.Text(HttpStatus::Ok, "pong");
    return yaclib::MakeTask();
  }
};

class BytesHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    size_t remaining = ParseUInt(request.Query("n"));
    writer.WriteHeadChunked(HttpStatus::Ok, "application/octet-stream");
    constexpr size_t kPiece = 64 * 1024;
    std::string piece;
    size_t offset = 0;
    while (remaining > 0 && !writer.Broken()) {
      const size_t take = std::min(remaining, kPiece);
      piece.resize(take);
      for (size_t i = 0; i < take; ++i) {
        piece[i] = static_cast<char>('A' + ((offset + i) % 26));
      }
      writer.Write(piece);
      remaining -= take;
      offset += take;
      co_await writer.Drain();
    }
    writer.Finish();
    co_return {};
  }
};

class FuzzHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    size_t length = 0;
    for (const auto buffer : request.body) {
      length += buffer.size();
    }
    writer.Json(HttpStatus::Ok, absl::StrCat(R"({"received":)", length, "}"));
    return yaclib::MakeTask();
  }
};

class ScalarQueryHandler final : public HttpHandler {
 public:
  explicit ScalarQueryHandler(std::string_view query) : _query{query} {}

  yaclib::Task<> Handle(RequestContext& context, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    auto result = co_await context.RunQuery(_query, false);
    if (result->HasError()) {
      writer.Error(HttpStatus::InternalError, "query_failed");
    } else {
      writer.Text(HttpStatus::Ok,
                  result->Collection().GetValue(0, 0).ToString());
    }
    co_return {};
  }

 private:
  std::string_view _query;
};

class CopyHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& context, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    http::CopyResponse output{writer, "application/octet-stream", {}, 0};
    auto& sql = context.Connection();
    auto& connection = ConnectionContext::Get(*sql.context);
    connection.SetSideChannel<connector::CopyOutput>(&output);
    absl::Cleanup detach = [&] {
      connection.SetSideChannel<connector::CopyOutput>(nullptr);
    };
    std::unique_ptr<duckdb::QueryResult> result;
    try {
      const auto text = FlattenBody(request.body);
      duckdb::ParseIterator statements{*sql.context, text};
      statements.ParseAhead();
      while (statements.Peek()) {
        result = co_await context.RunStatement(statements.GetStatement());
        if (result->HasError()) {
          break;
        }
        SDB_PARK_ONCE_ON_FAILURE("pause_between_statements");
      }
    } catch (const std::exception& e) {
      result = std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{e});
    }
    if (!result) {
      result = std::make_unique<duckdb::QueryResult>(
        duckdb::ErrorData{"the request holds no SQL statement"});
    }
    if (!result->HasError()) {
      output.Finish();
    } else if (!writer.HeadWritten()) {
      writer.Text(HttpStatus::BadRequest, result->GetError());
    }
    co_return {};
  }
};

class StatusHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    size_t raw = ParseUInt(request.Query("code"));
    if (raw == 0) {
      raw = 200;
    }
    const int code = static_cast<int>(std::clamp<size_t>(raw, 100, 599));
    writer.Json(static_cast<HttpStatus>(code),
                absl::StrCat(R"({"code":)", code, "}"));
    return yaclib::MakeTask();
  }
};

}  // namespace

std::unique_ptr<HttpHandler> Make(Endpoint endpoint) {
  switch (endpoint) {
    case Endpoint::Echo:
      return std::make_unique<EchoHandler>();
    case Endpoint::Ping:
      return std::make_unique<PingHandler>();
    case Endpoint::Bytes:
      return std::make_unique<BytesHandler>();
    case Endpoint::Fuzz:
      return std::make_unique<FuzzHandler>();
    case Endpoint::Status:
      return std::make_unique<StatusHandler>();
    case Endpoint::SessionUser:
      return std::make_unique<ScalarQueryHandler>("SELECT current_user");
    case Endpoint::SystemUser:
      return std::make_unique<ScalarQueryHandler>("SELECT system_user");
    case Endpoint::IsSuperuser:
      return std::make_unique<ScalarQueryHandler>(
        "SELECT current_setting('is_superuser')");
    case Endpoint::Copy:
      return std::make_unique<CopyHandler>();
  }
  SDB_UNREACHABLE();
}

}  // namespace sdb::network::http::test
