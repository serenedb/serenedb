//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_execute.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class LogicalExecute : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXECUTE;

public:
	explicit LogicalExecute(std::shared_ptr<PreparedStatementData> prepared_p)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_EXECUTE), prepared(std::move(prepared_p)) {
		D_ASSERT(prepared);
		types = prepared->types;
	}

	std::shared_ptr<PreparedStatementData> prepared;
	std::shared_ptr<PreparedStatementEntry> statement;
	bool custom_plan = false;
	bool replaces_plan = false;

public:
	//! Skips the serialization check in VerifyPlan
	bool SupportSerialization() const override {
		return false;
	}

	bool RequireOptimizer() const override {
		return !children.empty() && children[0]->RequireOptimizer();
	}

protected:
	void ResolveTypes() override {
		types = prepared->types;
	}
	std::vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(TableIndex(0), types.size());
	}
};
} // namespace duckdb
