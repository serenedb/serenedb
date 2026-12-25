//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/planner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/bound_parameter_map.hpp"

namespace duckdb {
class ClientContext;
class PreparedStatementData;

//! The planner creates a logical query plan from the parsed SQL statements
//! using the Binder and LogicalPlanGenerator.
class Planner {
	friend class Binder;

public:
	explicit Planner(ClientContext &context);

public:
	std::unique_ptr<LogicalOperator> plan;
	std::vector<Identifier> names;
	std::vector<LogicalType> types;
	identifier_map_t<BoundParameterData> parameter_data;
	// per-identifier type hints for parameter binding (e.g. PG OIDs
	// from the Parse message). Type-only -- does not constant-fold.
	case_insensitive_map_t<LogicalType> parameter_type_hints;

	std::shared_ptr<Binder> binder;
	ClientContext &context;

	StatementProperties properties;
	bound_parameter_map_t value_map;

public:
	void CreatePlan(std::unique_ptr<SQLStatement> statement);
	//! Apply the execution planner's optimizer policy, including mandatory rewrites.
	void Optimize();
	static void VerifyPlan(ClientContext &context, std::unique_ptr<LogicalOperator> &op,
	                       optional_ptr<bound_parameter_map_t> map = nullptr);

private:
	void CreatePlan(SQLStatement &statement);
	std::shared_ptr<PreparedStatementData> PrepareSQLStatement(std::unique_ptr<SQLStatement> statement);
};
} // namespace duckdb
