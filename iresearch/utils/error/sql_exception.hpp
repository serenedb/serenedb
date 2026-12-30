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

#include <absl/functional/function_ref.h>

#include <exception>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"

namespace irs {

class SqlException : public std::exception {
 public:
  explicit SqlException(pg::SqlErrorData&& error) noexcept;
  ~SqlException() override;

  const char* what() const noexcept final { return _error.errmsg.c_str(); }
  const pg::SqlErrorData& Error() const noexcept { return _error; }
  const std::string& Message() const noexcept { return _error.errmsg; }
  int Code() const noexcept { return _error.errcode; }

 private:
  pg::SqlErrorData _error;
};

struct ParameterNotResolved final : SqlException {
  ParameterNotResolved();
};

struct StatementAborted : SqlException {
  using SqlException::SqlException;
};

struct SqlError : SqlException {
  using SqlException::SqlException;
};

struct InputError : SqlError {
  using SqlError::SqlError;
};

#define SDB_CONDITION(name, errcode, base) \
  struct name : base {                     \
    using base::base;                      \
  };
#include "iresearch/utils/error/conditions.gen.inc"
#undef SDB_CONDITION

[[noreturn]] void ThrowSqlError(pg::SqlErrorData error);
[[noreturn]] void ThrowSqlError(
  absl::FunctionRef<void(pg::SqlErrorData&)> fill);

std::exception_ptr MakeSqlError(pg::SqlErrorData error);

namespace pg {

SqlErrorData ToSqlError(const std::exception& exception);
SqlErrorData ToSqlError(const std::exception_ptr& exception);

[[noreturn]] void ThrowWithContext(std::string_view context,
                                   const std::exception& exception);

}  // namespace pg
}  // namespace irs
