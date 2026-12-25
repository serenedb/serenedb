//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/debug_statement_verification.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/fault_points.hpp"

namespace duckdb {

enum class DebugStatementVerification : uint8_t {
	NONE,
	COPY_STATEMENT,
	REPARSE_STATEMENT,
	SERIALIZE_STATEMENT,
	PREPARED_STATEMENT,
	EXPLAIN_STATEMENT,
	EXPLAIN_SQL,
	EXPLAIN_SQL_STRICT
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

} // namespace duckdb
