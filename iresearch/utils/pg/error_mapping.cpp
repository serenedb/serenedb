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

#include "iresearch/utils/pg/error_mapping.hpp"

#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include <iresearch/common/exception.hpp>
#include <iresearch/common/stacktrace.hpp>
#include <string_view>
#include <system_error>
#include <utility>

#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/error_position.hpp"
#include "iresearch/utils/pg/sql_exception.hpp"

namespace irs {
namespace {

thread_local const ErrorPositionScope* gErrorPosition = nullptr;

}  // namespace

std::string CaptureStackTracePointers() {
  return duckdb::StackTrace::GetStacktracePointers();
}

ErrorPositionScope::ErrorPositionScope(uint32_t offset,
                                       uint32_t length) noexcept
  : _location{offset, length}, _outer{std::exchange(gErrorPosition, this)} {
  if (!_location.IsValid() && _outer) {
    _location = _outer->_location;
  }
}

ErrorPositionScope::~ErrorPositionScope() { gErrorPosition = _outer; }

const pg::SqlErrorLocation* ErrorPositionScope::Current() noexcept {
  return gErrorPosition ? &gErrorPosition->_location : nullptr;
}

void CompleteSqlError(pg::SqlErrorData& data) {
  if (const auto* position = ErrorPositionScope::Current();
      position && !data.location.IsValid()) {
    data.location = *position;
  }
  if (data.errcode == ERRCODE_INTERNAL_ERROR &&
      data.stack_trace_pointers.empty()) {
    data.stack_trace_pointers = CaptureStackTracePointers();
  }
}

}  // namespace irs
namespace irs::pg {
namespace {

uint32_t LocationLength(
  const irs::containers::NodeHashMap<std::string, std::string>& extra) {
  const auto it = extra.find("location");
  if (it == extra.end()) {
    return 0;
  }
  const std::string_view text = it->second;
  const auto comma = text.find(',');
  uint32_t length = 0;
  if (comma == std::string_view::npos || !text.ends_with(']') ||
      !absl::SimpleAtoi(text.substr(comma + 1, text.size() - comma - 2),
                        &length)) {
    return 0;
  }
  return length;
}

int DuckExceptionToErrcode(const duckdb::ErrorData& error) {
  switch (error.Type()) {
    case duckdb::ExceptionType::IO: {
      const auto& extra = error.ExtraInfo();
      if (const auto it = extra.find("errno"); it != extra.end()) {
        const auto& text = it->second;
        int value = 0;
        if (fast_float::from_chars(text.data(), text.data() + text.size(),
                                   value)
              .ec == std::errc{}) {
          return ErrcodeForFileAccess(value);
        }
      }
      return ERRCODE_IO_ERROR;
    }
    case duckdb::ExceptionType::FATAL:
      return ERRCODE_IO_ERROR;
    case duckdb::ExceptionType::HTTP:
      return ERRCODE_CONNECTION_EXCEPTION;
    default:
      return ERRCODE_INTERNAL_ERROR;
  }
}

[[noreturn]] void ThrowInContext(std::string_view context, SqlErrorData error,
                                 std::source_location location) {
  error.errmsg = absl::StrCat(context, ": ", error.errmsg);
  error.location = {};
  throw irs::SqlException{std::move(error), location};
}

}  // namespace

SqlErrorData DuckErrorToSqlData(const duckdb::ErrorData& error) {
  SqlErrorData data{
    .errcode = DuckExceptionToErrcode(error),
    .errmsg = error.RawMessage(),
  };
  if (auto it = error.ExtraInfo().find("position");
      it != error.ExtraInfo().end()) {
    uint32_t offset = 0;
    if (absl::SimpleAtoi(it->second, &offset)) {
      data.location = {offset, LocationLength(error.ExtraInfo())};
    }
  }
  if (auto it = error.ExtraInfo().find("detail");
      it != error.ExtraInfo().end()) {
    data.errdetail = it->second;
  }
  if (auto it = error.ExtraInfo().find("hint"); it != error.ExtraInfo().end()) {
    data.errhint = it->second;
  }
  if (auto it = error.ExtraInfo().find("context");
      it != error.ExtraInfo().end()) {
    data.context = it->second;
  }
  return data;
}

SqlErrorData ToSqlError(const std::exception& exception) {
  if (const auto* sql = dynamic_cast<const irs::SqlException*>(&exception)) {
    return sql->Error();
  }
  return duckdb::ErrorData{exception}.Error();
}

SqlErrorData ToSqlError(const duckdb::ErrorData& error) {
  return error.Error();
}

void ThrowWithContext(std::string_view context, const std::exception& exception,
                      std::source_location location) {
  ThrowInContext(context, ToSqlError(exception), location);
}

void ThrowWithContext(std::string_view context, const duckdb::ErrorData& error,
                      std::source_location location) {
  ThrowInContext(context, ToSqlError(error), location);
}

}  // namespace irs::pg
