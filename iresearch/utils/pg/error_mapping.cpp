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

#include <absl/strings/str_cat.h>

#include <iresearch/common/exception.hpp>
#include <iresearch/common/stacktrace.hpp>
#include <string_view>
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

void ThrowSqlError(absl::FunctionRef<void(pg::SqlErrorData&)> fill,
                   std::source_location location) {
  pg::SqlErrorData data;
  data.errcode = ERRCODE_INTERNAL_ERROR;
  fill(data);
  CompleteSqlError(data);
  throw SqlException{std::move(data), location};
}

}  // namespace irs
namespace irs::pg {

SqlErrorData::SqlErrorData() = default;
SqlErrorData::SqlErrorData(const SqlErrorData&) = default;
SqlErrorData::SqlErrorData(SqlErrorData&&) noexcept = default;
SqlErrorData& SqlErrorData::operator=(const SqlErrorData&) = default;
SqlErrorData& SqlErrorData::operator=(SqlErrorData&&) noexcept = default;
SqlErrorData::~SqlErrorData() = default;

namespace {

[[noreturn]] void ThrowInContext(std::string_view context, SqlErrorData error,
                                 std::source_location location) {
  error.errmsg = absl::StrCat(context, ": ", error.errmsg);
  error.location = {};
  throw irs::SqlException{std::move(error), location};
}

}  // namespace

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
