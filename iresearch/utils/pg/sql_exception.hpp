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

#include <exception>
#include <source_location>
#include <string>

#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_error.hpp"

namespace irs {

std::string CaptureStackTracePointers();
void CompleteSqlError(pg::SqlErrorData& data);

class SqlException final : public std::exception {
 public:
  SqlException(pg::SqlErrorData&& err, std::source_location location)
    : _data{std::move(err)} {
    _data.source = location;
  }

  const char* what() const noexcept final { return _data.errmsg.c_str(); }
  const std::string& Message() const noexcept { return _data.errmsg; }
  const pg::SqlErrorData& Error() const noexcept { return _data; }

 private:
  pg::SqlErrorData _data;
};

template<typename Build>
[[noreturn, gnu::cold, gnu::noinline]] void ThrowSqlError(
  Build build, std::source_location location) {
  auto data = build();
  CompleteSqlError(data);
  throw SqlException{std::move(data), location};
}

}  // namespace irs

#define THROW_SQL_ERROR_FROM_DATA(sqlData)        \
  ::irs::ThrowSqlError([&] { return (sqlData); }, \
                       std::source_location::current())
