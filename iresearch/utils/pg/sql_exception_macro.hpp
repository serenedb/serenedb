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

#define ERR_MSG(...) sdb_sql_error_data.errmsg = absl::StrCat(__VA_ARGS__)
#define ERR_HINT(...) sdb_sql_error_data.errhint = absl::StrCat(__VA_ARGS__)
#define ERR_DETAIL(...) sdb_sql_error_data.errdetail = absl::StrCat(__VA_ARGS__)
#define ERR_CONTEXT(...) sdb_sql_error_data.context = absl::StrCat(__VA_ARGS__)
#define ERR_SCHEMA(...) \
  sdb_sql_error_data.schema_name = absl::StrCat(__VA_ARGS__)
#define ERR_TABLE(...) sdb_sql_error_data.table_name = absl::StrCat(__VA_ARGS__)
#define ERR_COLUMN(...) \
  sdb_sql_error_data.column_name = absl::StrCat(__VA_ARGS__)
#define ERR_DATATYPE(...) \
  sdb_sql_error_data.datatype_name = absl::StrCat(__VA_ARGS__)
#define ERR_CONSTRAINT(...) \
  sdb_sql_error_data.constraint_name = absl::StrCat(__VA_ARGS__)
#define ERR_HTTP_STATUS(status)                  \
  sdb_sql_error_data.http_status = (status),     \
  sdb_sql_error_data.errcode =                   \
    ::irs::pg::ErrcodeForHttpStatus(sdb_sql_error_data.http_status)

#define SQL_ERROR_BUILDER(...)                \
  [&] {                                       \
    irs::pg::SqlErrorData sdb_sql_error_data; \
    ERR_CODE(ERRCODE_INTERNAL_ERROR);         \
    __VA_ARGS__;                              \
    return sdb_sql_error_data;                \
  }

#define SQL_ERROR_DATA(...) SQL_ERROR_BUILDER(__VA_ARGS__)()

#define THROW_SQL_ERROR(...)                           \
  ::irs::ThrowSqlError(SQL_ERROR_BUILDER(__VA_ARGS__), \
                       std::source_location::current())

#define SDB_ENSURE(expr, ...)                                                \
  if (!(expr)) [[unlikely]] {                                                \
    SDB_ASSERT(false __VA_OPT__(, ) __VA_ARGS__);                            \
    ::irs::ThrowSqlError(                                                    \
      [&] {                                                                  \
        irs::pg::SqlErrorData sdb_sql_error_data;                            \
        sdb_sql_error_data.errcode = ERRCODE_INTERNAL_ERROR;                 \
        sdb_sql_error_data.errmsg = absl::StrCat(__VA_ARGS__);               \
        if (sdb_sql_error_data.errmsg.empty()) {                             \
          sdb_sql_error_data.errmsg = "condition '" #expr "' not satisfied"; \
        }                                                                    \
        return sdb_sql_error_data;                                           \
      },                                                                     \
      std::source_location::current());                                      \
  }
