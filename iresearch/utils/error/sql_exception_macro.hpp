////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"

namespace irs::pg {

struct ErrorCode {
  int errcode;
};

struct ErrorRemote {};

struct ErrorHttpStatus {
  uint16_t status;
};

template<std::string SqlErrorData::* Field>
struct ErrorField {
  static constexpr auto kField = Field;
};

template<typename T>
using ErrorArg =
  std::conditional_t<std::is_convertible_v<const T&, std::string_view> &&
                       !std::is_pointer_v<T>,
                     std::string_view, T>;

template<typename... Args>
[[gnu::cold]] std::unique_ptr<SqlErrorData> NewErrorFrom(Args... args) {
  auto error = std::make_unique<SqlErrorData>();
  error->errcode = ERRCODE_INTERNAL_ERROR;
  auto* text = &error->errmsg;
  const auto add = [&]<typename T>(T arg) {
    if constexpr (requires { T::kField; }) {
      text = &((*error).*T::kField);
    } else if constexpr (std::is_same_v<T, ErrorCode>) {
      error->errcode = arg.errcode;
    } else if constexpr (std::is_same_v<T, ErrorRemote>) {
      error->remote = true;
    } else if constexpr (std::is_same_v<T, ErrorHttpStatus>) {
      error->http_status = arg.status;
    } else if constexpr (std::is_same_v<T, duckdb::QueryLocation>) {
      duckdb::SetLocation(*error, arg);
    } else {
      absl::StrAppend(text, arg);
    }
  };
  (add(args), ...);
  return error;
}

template<typename... Args>
[[noreturn, gnu::cold]] void ThrowErrorFrom(Args... args) {
  auto* error = NewErrorFrom<Args...>(args...).release();
  ThrowSqlError(error);
}

template<typename... Ts>
IRS_FORCE_INLINE std::unique_ptr<SqlErrorData> NewError(const Ts&... args) {
  return NewErrorFrom<ErrorArg<Ts>...>(args...);
}

template<typename... Ts>
[[noreturn]] IRS_FORCE_INLINE void ThrowError(const Ts&... args) {
  ThrowErrorFrom<ErrorArg<Ts>...>(args...);
}

}  // namespace irs::pg

#define SDB_ERROR_FIELD(field) \
  ::irs::pg::ErrorField<&::irs::pg::SqlErrorData::field> {}

#define ERR_CODE(code) \
  ::irs::pg::ErrorCode { code }
#define ERR_REMOTE() \
  ::irs::pg::ErrorRemote {}
#define ERR_HTTP_STATUS(status) \
  ::irs::pg::ErrorHttpStatus { status }
#define CURSOR_POS(location) ::duckdb::LocationOf(location)

#define ERR_MSG(...) SDB_ERROR_FIELD(errmsg), __VA_ARGS__
#define ERR_HINT(...) SDB_ERROR_FIELD(errhint), __VA_ARGS__
#define ERR_DETAIL(...) SDB_ERROR_FIELD(errdetail), __VA_ARGS__
#define ERR_CONTEXT(...) SDB_ERROR_FIELD(context), __VA_ARGS__
#define ERR_SCHEMA(name) SDB_ERROR_FIELD(schema), name
#define ERR_TABLE(name) SDB_ERROR_FIELD(table), name
#define ERR_COLUMN(name) SDB_ERROR_FIELD(column), name
#define ERR_DATATYPE(name) SDB_ERROR_FIELD(datatype), name
#define ERR_CONSTRAINT(name) SDB_ERROR_FIELD(constraint), name

#define SQL_ERROR_DATA(...) \
  ::irs::pg::TakeSqlError(::irs::pg::NewError(__VA_ARGS__))
#define THROW_SQL_ERROR(...) ::irs::pg::ThrowError(__VA_ARGS__)

#define SDB_ENSURE_TEXT(condition) "condition '" condition "' not satisfied"
#define SDB_ENSURE_TEXT_GIVEN(condition, ...) __VA_ARGS__
#define SDB_ENSURE(expr, ...)                                                  \
  if (!(expr)) [[unlikely]] {                                                  \
    SDB_ASSERT(false __VA_OPT__(, ) __VA_ARGS__);                              \
    THROW_SQL_ERROR(ERR_MSG(                                                   \
      SDB_ENSURE_TEXT##__VA_OPT__(_GIVEN)(#expr __VA_OPT__(, ) __VA_ARGS__))); \
  }
