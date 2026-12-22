//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/active_query_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include "server/session/progress/bar.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {
class BaseQueryResult;

struct ActiveQueryContext {
public:
	//! The query that is currently being executed
	std::string query;
	//! Prepared statement data
	std::shared_ptr<PreparedStatementData> prepared;
	//! The query executor
	std::unique_ptr<Executor> executor;
	//! The progress bar
	std::unique_ptr<ProgressBar> progress_bar;

public:
	void SetOpenResult(BaseQueryResult &result) {
		open_result = &result;
	}
	bool IsOpenResult(BaseQueryResult &result) {
		return open_result == &result;
	}
	bool HasOpenResult() const {
		return open_result != nullptr;
	}

private:
	//! The currently open result
	BaseQueryResult *open_result = nullptr;
};

} // namespace duckdb
