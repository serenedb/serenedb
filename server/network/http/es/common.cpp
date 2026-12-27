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

#include "network/http/es/common.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <simdjson.h>

#include <chrono>
#include <iresearch/common/error_data.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <utility>

#include "connector/functions/es_number.hpp"
#include "network/pg/wire_frames.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

int64_t TookMs(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
           std::chrono::steady_clock::now() - start)
    .count();
}

void AppendError(sdb::utils::JsonBuilder& sb, std::string_view type,
                 std::string_view reason) {
  sb.AppendRaw(R"({"type":)");
  sb.AppendQuoted(type);
  sb.AppendRaw(R"(,"reason":)");
  sb.AppendQuoted(reason);
  sb.AppendRaw("}");
}

void WriteError(HttpResponseWriter& writer, HttpStatus status,
                std::string_view type, std::string_view reason) {
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw(R"({"error":)");
  AppendError(sb, type, reason);
  sb.AppendRaw(R"(,"status":)");
  sb.Append(static_cast<int64_t>(std::to_underlying(status)));
  sb.AppendRaw("}");
  WriteJson(writer, status, std::string_view{sb.View()});
}

void WriteIndexNotFound(HttpResponseWriter& writer, std::string_view index) {
  WriteError(writer, HttpStatus::NotFound, "index_not_found_exception",
             absl::StrCat("no such index [", index, "]"));
}

EsError DescribeError(const duckdb::ErrorData& error, std::string_view index) {
  auto data = irs::pg::ToSqlError(error);
  switch (data.errcode) {
    case ERRCODE_UNDEFINED_TABLE:
      return {HttpStatus::NotFound, "index_not_found_exception",
              index.empty() || absl::StartsWith(data.errmsg, "no such index [")
                ? std::move(data.errmsg)
                : absl::StrCat("no such index [", index, "]")};
    case ERRCODE_NO_DATA_FOUND:
      return {HttpStatus::NotFound, "document_missing_exception",
              std::move(data.errmsg)};
    case ERRCODE_DUPLICATE_TABLE:
      return {HttpStatus::BadRequest, "resource_already_exists_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_NAME:
      return {HttpStatus::BadRequest, "invalid_index_name_exception",
              std::move(data.errmsg)};
    case ERRCODE_RESERVED_NAME:
      return {HttpStatus::BadRequest, "invalid_alias_name_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_JSON_TEXT:
      return {HttpStatus::BadRequest, "x_content_parse_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_PARAMETER_VALUE:
      return {HttpStatus::BadRequest, "illegal_argument_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_OBJECT_DEFINITION:
      return {HttpStatus::BadRequest, "parse_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_TEXT_REPRESENTATION:
      return {HttpStatus::BadRequest, "mapper_parsing_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_COLUMN_DEFINITION:
      return {HttpStatus::BadRequest, "strict_dynamic_mapping_exception",
              std::move(data.errmsg)};
    case ERRCODE_UNIQUE_VIOLATION:
      return {HttpStatus::Conflict, "version_conflict_engine_exception",
              std::move(data.errmsg)};
    case ERRCODE_UNDEFINED_COLUMN:
      return {HttpStatus::BadRequest, "query_shard_exception",
              std::move(data.errmsg)};
    case ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION:
    case ERRCODE_INSUFFICIENT_PRIVILEGE:
      return {HttpStatus::Forbidden, "security_exception",
              std::move(data.errmsg)};
    case ERRCODE_TOO_MANY_CONNECTIONS:
    case ERRCODE_OBJECT_IN_USE:
    case ERRCODE_T_R_SERIALIZATION_FAILURE:
      return {HttpStatus::TooManyRequests, "es_rejected_execution_exception",
              std::move(data.errmsg)};
    default:
      return {HttpStatus::InternalError, "exception", std::move(data.errmsg)};
  }
}

EsError DescribeWriteError(const duckdb::ErrorData& error,
                           std::string_view index) {
  auto failure = DescribeError(error, index);
  if (failure.type == "mapper_parsing_exception") {
    failure.type = "document_parsing_exception";
  }
  return failure;
}

void WriteSqlError(HttpResponseWriter& writer, const duckdb::ErrorData& error,
                   std::string_view index) {
  const auto failure = DescribeError(error, index);
  WriteError(writer, failure.status, failure.type, failure.reason);
}

std::optional<std::string> ReadTextBody(const HttpRequest& request,
                                        HttpResponseWriter& writer) {
  auto body = FlattenBody(request.body);
  if (!irs::utf8_utils::IsValid(body.data(), body.size())) {
    WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
               "request body must be valid UTF-8");
    return std::nullopt;
  }
  return body;
}

std::string NumberSql(double value) { return absl::StrFormat("%.9g", value); }

void AppendDate(sdb::utils::JsonBuilder& sb,
                const connector::EsDateFormat& format, int64_t ms, bool nanos,
                int64_t offset) {
  if (nanos) {
    sb.AppendQuoted(std::string_view{format.WriteNanos(ms)});
    return;
  }
  const auto date = connector::EsDateFromEpochMs(ms);
  SDB_ENSURE(date, "a stored date is in range");
  sb.AppendQuoted(std::string_view{format.Write(date->first, offset)});
}

std::string DoubleSql(double value) {
  return absl::StrCat(connector::EsShortText(value), "::DOUBLE");
}

}  // namespace sdb::network::http::es
