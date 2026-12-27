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

#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "connector/functions/es_date.hpp"
#include "network/http/common.hpp"
#include "network/http/handler.hpp"
#include "network/http/response_writer.hpp"
#include "server/utils/message_buffer.hpp"
#include "utils/json_builder.hpp"

namespace duckdb {

class ErrorData;
}

namespace sdb::network::http::es {

// Official ES clients (and esrally) refuse to talk to a server whose
// responses lack the product check header.
inline constexpr std::string_view kProductHeader =
  "X-Elastic-Product: Elasticsearch\r\n";

inline void WriteJson(HttpResponseWriter& writer, HttpStatus status,
                      std::string_view body) {
  writer.Fixed(status, kJsonContentType, body, kProductHeader);
}

inline void WriteText(HttpResponseWriter& writer, HttpStatus status,
                      std::string_view body) {
  writer.Fixed(status, "text/plain", body, kProductHeader);
}

// ES error envelope: {"error":{"type":...,"reason":...},"status":N}.
void WriteError(HttpResponseWriter& writer, HttpStatus status,
                std::string_view type, std::string_view reason);

// {"type":...,"reason":...}
void AppendError(sdb::utils::JsonBuilder& sb, std::string_view type,
                 std::string_view reason);

void WriteIndexNotFound(HttpResponseWriter& writer, std::string_view index);

struct EsError {
  HttpStatus status;
  std::string_view type;
  std::string reason;
};

EsError DescribeError(const duckdb::ErrorData& error, std::string_view index);
// Of a document that can't be stored.
EsError DescribeWriteError(const duckdb::ErrorData& error,
                           std::string_view index);

// Maps a failed es_*() call to the ES error envelope. Rethrows the ErrorData
// (which preserves the original exception) to recover the typed SqlException
// and its sqlstate; raw DuckDB errors go through the wire-frame
// ExceptionType mapping. A missing table (42P01) becomes the canonical
// index_not_found reason when the handler passes its index name.
void WriteSqlError(HttpResponseWriter& writer, const duckdb::ErrorData& error,
                   std::string_view index = {});

// nullopt = the error is written.
std::optional<std::string> ReadTextBody(const HttpRequest& request,
                                        HttpResponseWriter& writer);

std::string NumberSql(double value);
std::string DoubleSql(double value);

// ms = nanoseconds for a date_nanos, offset = of the zone to show it in.
void AppendDate(sdb::utils::JsonBuilder& sb,
                const connector::EsDateFormat& format, int64_t ms,
                bool nanos = false, int64_t offset = 0);

int64_t TookMs(std::chrono::steady_clock::time_point start);

}  // namespace sdb::network::http::es
