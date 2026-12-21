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
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception.hpp"

// Postgres style error. The carrier variable has a collision-proof name so
// expressions inside ERR_MSG(...) can safely reference a caller-side `error`.
#define ERR_CODE(code) sdb_sql_error_data.errcode = (code)
#define CURSOR_POS(query_location)                            \
  sdb_sql_error_data.location = ::irs::pg::SqlErrorLocation { \
    (query_location).offset, (query_location).length          \
  }

#define ERR_MSG(...) \
  absl::StrAppend(&sdb_sql_error_data.errmsg __VA_OPT__(, ) __VA_ARGS__)
#define ERR_HINT(...) \
  absl::StrAppend(&sdb_sql_error_data.errhint __VA_OPT__(, ) __VA_ARGS__)
#define ERR_DETAIL(...) \
  absl::StrAppend(&sdb_sql_error_data.errdetail __VA_OPT__(, ) __VA_ARGS__)
#define ERR_CONTEXT(...) \
  absl::StrAppend(&sdb_sql_error_data.context __VA_OPT__(, ) __VA_ARGS__)
#define ERR_SCHEMA(...) \
  absl::StrAppend(&sdb_sql_error_data.schema_name __VA_OPT__(, ) __VA_ARGS__)
#define ERR_TABLE(...) \
  absl::StrAppend(&sdb_sql_error_data.table_name __VA_OPT__(, ) __VA_ARGS__)
#define ERR_COLUMN(...) \
  absl::StrAppend(&sdb_sql_error_data.column_name __VA_OPT__(, ) __VA_ARGS__)
#define ERR_DATATYPE(...)                                  \
  absl::StrAppend(&sdb_sql_error_data.datatype_name __VA_OPT__(, ) \
                    __VA_ARGS__)
#define ERR_CONSTRAINT(...)                                  \
  absl::StrAppend(&sdb_sql_error_data.constraint_name __VA_OPT__(, ) \
                    __VA_ARGS__)
#define ERR_HTTP_STATUS(status)              \
  sdb_sql_error_data.http_status = (status), \
  sdb_sql_error_data.errcode =               \
    ::irs::pg::ErrcodeForHttpStatus(sdb_sql_error_data.http_status)

#define SQL_ERROR_DATA(...)                   \
  [&] {                                       \
    irs::pg::SqlErrorData sdb_sql_error_data; \
    ERR_CODE(ERRCODE_INTERNAL_ERROR);         \
    __VA_ARGS__;                              \
    return sdb_sql_error_data;                \
  }()

#define THROW_SQL_ERROR(...)                                            \
  ::irs::ThrowSqlError(                                                 \
    [&](irs::pg::SqlErrorData& sdb_sql_error_data) { __VA_ARGS__; }, \
    std::source_location::current())

#define SDB_ENSURE(expr, ...)                                                \
  if (!(expr)) [[unlikely]] {                                                \
    SDB_ASSERT(false __VA_OPT__(, ) __VA_ARGS__);                            \
    ::irs::ThrowSqlError(                                                    \
      [&](irs::pg::SqlErrorData& sdb_sql_error_data) {                       \
        ERR_MSG(__VA_ARGS__);                                                \
        if (sdb_sql_error_data.errmsg.empty()) {                             \
          sdb_sql_error_data.errmsg = "condition '" #expr "' not satisfied"; \
        }                                                                    \
      },                                                                     \
      std::source_location::current());                                      \
  }
