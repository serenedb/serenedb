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

#include "server/network/http/es/common.hpp"

#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <utility>

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/json/builder.hpp"
#include "server/network/pg/wire_frames.hpp"

namespace sdb::network::http::es {
namespace {

std::string_view ExceptionOf(int errcode, HttpStatus status) noexcept {
  switch (errcode) {
    case ERRCODE_UNDEFINED_TABLE:
      return "index_not_found_exception";
    case ERRCODE_DUPLICATE_TABLE:
      return "resource_already_exists_exception";
    case ERRCODE_INVALID_NAME:
      return "invalid_index_name_exception";
    case ERRCODE_INVALID_PARAMETER_VALUE:
      return "illegal_argument_exception";
    case ERRCODE_UNIQUE_VIOLATION:
      return "version_conflict_engine_exception";
    case ERRCODE_TOO_MANY_CONNECTIONS:
      return "es_rejected_execution_exception";
    default:
      break;
  }
  if (status == HttpStatus::Forbidden) {
    return "security_exception";
  }
  if (status != HttpStatus::BadRequest) {
    return "exception";
  }
  switch (ERRCODE_TO_CATEGORY(errcode)) {
    case ERRCODE_DATA_EXCEPTION:
      return "mapper_parsing_exception";
    case ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION:
      return "query_shard_exception";
    default:
      return "illegal_argument_exception";
  }
}

}  // namespace

void WriteError(HttpResponseWriter& writer, HttpStatus status,
                std::string_view type, std::string_view reason) {
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw(R"({"error":{"type":)");
  sb.AppendQuoted(type);
  sb.AppendRaw(R"(,"reason":)");
  sb.AppendQuoted(reason);
  sb.AppendRaw(R"(},"status":)");
  sb.Append(static_cast<int64_t>(std::to_underlying(status)));
  sb.AppendRaw("}");
  WriteJson(writer, status, std::string_view{sb.View()});
}

void WriteIndexNotFound(HttpResponseWriter& writer, std::string_view index) {
  WriteError(writer, HttpStatus::NotFound, "index_not_found_exception",
             absl::StrCat("no such index [", index, "]"));
}

void WriteSqlError(HttpResponseWriter& writer,
                   const irs::pg::SqlErrorData& error, std::string_view index) {
  if (error.errcode == ERRCODE_UNDEFINED_TABLE && !index.empty()) {
    WriteIndexNotFound(writer, index);
    return;
  }
  const auto status = StatusOf(error.errcode);
  WriteError(writer, status, ExceptionOf(error.errcode, status), error.errmsg);
}

}  // namespace sdb::network::http::es
