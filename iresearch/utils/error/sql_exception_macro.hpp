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

#include "absl/strings/str_cat.h"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_exception.hpp"

// Postgres style error. The carrier variable has a collision-proof name so
// expressions inside ERR_MSG(...) can safely reference a caller-side `error`.
#define ERR_CODE(code) sdb_sql_error_data.errcode = (code)
#define CURSOR_POS(location) ::duckdb::SetLocation(sdb_sql_error_data, location)
#define ERR_REMOTE() sdb_sql_error_data.remote = true
#define ERR_HTTP_STATUS(status) sdb_sql_error_data.http_status = (status)

#define ERR_MSG(...) sdb_sql_error_data.errmsg = absl::StrCat(__VA_ARGS__)
#define ERR_HINT(...) sdb_sql_error_data.errhint = absl::StrCat(__VA_ARGS__)
#define ERR_DETAIL(...) sdb_sql_error_data.errdetail = absl::StrCat(__VA_ARGS__)
#define ERR_CONTEXT(...) sdb_sql_error_data.context = absl::StrCat(__VA_ARGS__)
#define ERR_SCHEMA(name) \
  sdb_sql_error_data.schema = std::string { name }
#define ERR_TABLE(name) \
  sdb_sql_error_data.table = std::string { name }
#define ERR_COLUMN(name) \
  sdb_sql_error_data.column = std::string { name }
#define ERR_CONSTRAINT(name) \
  sdb_sql_error_data.constraint = std::string { name }

#define SQL_ERROR_DATA(...)    \
  ::irs::pg::MakeSqlErrorData( \
    [&](::irs::pg::SqlErrorData& sdb_sql_error_data) { __VA_ARGS__; })

#define THROW_SQL_ERROR(...) \
  ::irs::ThrowSqlError(      \
    [&](::irs::pg::SqlErrorData& sdb_sql_error_data) { __VA_ARGS__; })

#define SDB_ENSURE(expr, ...)                                               \
  if (!(expr)) [[unlikely]] {                                               \
    SDB_ASSERT(false __VA_OPT__(, ) __VA_ARGS__);                           \
    ::irs::ThrowSqlError([&](::irs::pg::SqlErrorData& sdb_sql_error_data) { \
      ERR_MSG(__VA_ARGS__);                                                 \
      if (sdb_sql_error_data.errmsg.empty()) {                              \
        sdb_sql_error_data.errmsg = "condition '" #expr "' not satisfied";  \
      }                                                                     \
    });                                                                     \
  }
