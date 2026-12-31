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

#include "iresearch/utils/error/sql_exception.hpp"

#include <absl/strings/str_cat.h>

#include <concepts>
#include <new>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/system/stacktrace.hpp"

namespace irs {
namespace {

void KeepUtf8(std::string& text) {
  if (!utf8_utils::IsValid(text.data(), text.size())) {
    std::string valid;
    duckdb::RepairUtf8(text.data(), text.size(), "\uFFFD", valid);
    text = std::move(valid);
  }
}

template<typename Raise>
IRS_FORCE_INLINE auto RaiseByCode(pg::SqlErrorData& data, Raise raise) {
  for (auto* text :
       {&data.errmsg, &data.errdetail, &data.errhint, &data.context}) {
    KeepUtf8(*text);
  }
  if (data.errcode == ERRCODE_INTERNAL_ERROR && !data.remote &&
      data.stack_pointers.empty()) {
    data.stack_pointers = duckdb::StackTrace::GetStacktracePointers();
  }
  const auto raise_condition = [&]<typename Error>() IRS_FORCE_INLINE {
    if constexpr (std::derived_from<Error, StatementAborted>) {
      if (data.remote) {
        return raise.template operator()<SqlError>();
      }
    }
    return raise.template operator()<Error>();
  };
  for (auto code = data.errcode;; code = ERRCODE_TO_CATEGORY(code)) {
    switch (code) {
#define SDB_CONDITION(name, errcode, base) \
  case errcode:                            \
    return raise_condition.template operator()<name>();
#include "iresearch/utils/error/conditions.gen.inc"
#undef SDB_CONDITION
      default:
        if (ERRCODE_IS_CATEGORY(code)) {
          return raise.template operator()<SqlError>();
        }
    }
  }
}

[[noreturn]] IRS_FORCE_INLINE void Throw(pg::SqlErrorData& data) {
  RaiseByCode(data, [&]<typename Error>()
                      IRS_FORCE_INLINE { throw Error{std::move(data)}; });
  std::unreachable();
}

union WithoutCleanup {
  explicit WithoutCleanup(absl::FunctionRef<void(pg::SqlErrorData&)> fill)
    : data{.errcode = ERRCODE_INTERNAL_ERROR} {
    fill(data);
  }
  ~WithoutCleanup() {}

  pg::SqlErrorData data;
};

}  // namespace

SqlException::SqlException(pg::SqlErrorData&& error) noexcept
  : _error{std::move(error)} {}

SqlException::~SqlException() = default;

ParameterNotResolved::ParameterNotResolved()
  : SqlException{pg::SqlErrorData{
      .errcode = ERRCODE_INDETERMINATE_DATATYPE,
      .errmsg = "Parameter types could not be resolved",
    }} {}

void ThrowSqlError(pg::SqlErrorData error) { Throw(error); }

void ThrowSqlError(absl::FunctionRef<void(pg::SqlErrorData&)> fill) {
  WithoutCleanup error{fill};
  Throw(error.data);
}

std::exception_ptr MakeSqlError(pg::SqlErrorData error) {
  return RaiseByCode(error, [&]<typename Error>() {
    return std::make_exception_ptr(Error{std::move(error)});
  });
}

namespace pg {

SqlErrorData ToSqlError(const std::exception& exception) {
  if (const auto* sql = dynamic_cast<const SqlException*>(&exception)) {
    return sql->Error();
  }
  if (dynamic_cast<const std::bad_alloc*>(&exception)) {
    return {
      .errcode = ERRCODE_OUT_OF_MEMORY,
      .errmsg = "Allocation failure",
    };
  }
  return {
    .errcode = ERRCODE_INTERNAL_ERROR,
    .errmsg = exception.what(),
  };
}

SqlErrorData ToSqlError(const std::exception_ptr& exception) {
  try {
    std::rethrow_exception(exception);
  } catch (const std::exception& caught) {
    return ToSqlError(caught);
  } catch (...) {
    return {
      .errcode = ERRCODE_INTERNAL_ERROR,
      .errmsg = "unknown exception",
    };
  }
}

void ThrowWithContext(std::string_view context,
                      const std::exception& exception) {
  auto error = ToSqlError(exception);
  if (error.errcode == ERRCODE_QUERY_CANCELED) {
    throw;
  }
  error.errmsg.insert(0, absl::StrCat(context, ": "));
  error.cursorpos = -1;
  error.cursorlen = 0;
  ThrowSqlError(std::move(error));
}

}  // namespace pg
}  // namespace irs
