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

#pragma once

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

namespace duckdb {

enum class DebugStatementVerification : uint8_t {
  NONE,
  COPY_STATEMENT,
  REPARSE_STATEMENT,
  SERIALIZE_STATEMENT,
  PREPARED_STATEMENT,
  EXPLAIN_STATEMENT,
  EXPLAIN_SQL,
  EXPLAIN_SQL_STRICT,
};

inline DebugStatementVerification ArmedDebugStatementVerification() {
  SDB_IF_FAILURE("verify_statement_copy") {
    return DebugStatementVerification::COPY_STATEMENT;
  }
  SDB_IF_FAILURE("verify_statement_reparse") {
    return DebugStatementVerification::REPARSE_STATEMENT;
  }
  SDB_IF_FAILURE("verify_statement_serialize") {
    return DebugStatementVerification::SERIALIZE_STATEMENT;
  }
  SDB_IF_FAILURE("verify_statement_prepared") {
    return DebugStatementVerification::PREPARED_STATEMENT;
  }
  SDB_IF_FAILURE("verify_statement_explain") {
    return DebugStatementVerification::EXPLAIN_STATEMENT;
  }
  SDB_IF_FAILURE("verify_statement_explain_sql") {
    return DebugStatementVerification::EXPLAIN_SQL;
  }
  SDB_IF_FAILURE("verify_statement_explain_sql_strict") {
    return DebugStatementVerification::EXPLAIN_SQL_STRICT;
  }
  return DebugStatementVerification::NONE;
}

}  // namespace duckdb
