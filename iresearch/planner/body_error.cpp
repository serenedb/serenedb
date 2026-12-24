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

#include "iresearch/planner/body_error.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>

#include "catalog/kind.h"
#include "iresearch/common/error_data.hpp"

namespace duckdb {
namespace {

void AddBody(std::string& context, const sdb::catalog::Object& body) {
  const auto kind = [&] -> std::string_view {
    switch (body.header.kind) {
      using enum sdb::catalog::Kind;
      case Function:
        return "SQL function";
      case Trigger:
        return "trigger";
      case View:
        return "view";
      case Index:
        return "index";
      case Type:
        return "domain";
      default:
        return "table";
    }
  }();
  absl::StrAppend(&context, context.empty() ? "" : "\n", kind, " \"",
                  body.header.name, "\"");
}

bool IsComplete(const ErrorData& error) {
  switch (error.Type()) {
    case ExceptionType::PARAMETER_NOT_RESOLVED:
    case ExceptionType::PARAMETER_NOT_ALLOWED:
    case ExceptionType::INTERRUPT:
    case ExceptionType::OUT_OF_MEMORY:
    case ExceptionType::INTERNAL:
    case ExceptionType::FATAL:
      return true;
    default:
      return error.ExtraInfo().contains("position");
  }
}

}  // namespace

void ThrowInBody(const irs::SqlException& error,
                 const sdb::catalog::Object& body) {
  if (error.error().cursorpos > 0) {
    throw;
  }
  auto data = error.error();
  AddBody(data.context, body);
  throw irs::SqlException{std::move(data), error.location()};
}

void ThrowInBody(const Exception& error, const sdb::catalog::Object& body) {
  const ErrorData data{error};
  if (IsComplete(data)) {
    throw;
  }
  auto info = data.ExtraInfo();
  AddBody(info["context"], body);
  throw Exception{info, data.Type(), data.RawMessage()};
}

void ThrowAt(const irs::SqlException& error, QueryLocation location) {
  if (error.error().cursorpos > 0) {
    throw;
  }
  auto data = error.error();
  data.cursorpos = location.CursorPosition();
  throw irs::SqlException{std::move(data), error.location()};
}

void ThrowAt(const Exception& error, QueryLocation location) {
  const ErrorData data{error};
  if (IsComplete(data)) {
    throw;
  }
  auto info = data.ExtraInfo();
  Exception::SetQueryLocation(location, info);
  throw Exception{info, data.Type(), data.RawMessage()};
}

}  // namespace duckdb
