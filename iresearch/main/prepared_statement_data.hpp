//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/prepared_statement_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/common/unordered_set.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"
#include "iresearch/planner/bound_parameter_map.hpp"

namespace duckdb {
class CatalogEntry;
class ClientContext;
class PhysicalPlan;
class SQLStatement;

class PreparedStatementData {
public:
	DUCKDB_API explicit PreparedStatementData(StatementType type);
	DUCKDB_API ~PreparedStatementData();

	StatementType statement_type;
	//! The unbound SQL statement that was prepared
	unique_ptr<SQLStatement> unbound_statement;

	//! The physical plan.
	unique_ptr<PhysicalPlan> physical_plan;

	//! The result names of the transaction
	vector<Identifier> names;
	//! The result types of the transaction
	vector<LogicalType> types;

	//! The statement properties
	StatementProperties properties;

	//! The map of parameter index to the actual value entry
	bound_parameter_map_t value_map;

	case_insensitive_map_t<LogicalType> parameter_type_hints;
	idx_t current_role_id = DConstants::INVALID_INDEX;
	idx_t security_version = 0;

public:
	void CheckParameterCount(idx_t parameter_count);
	//! Whether or not the prepared statement data requires the query to rebound for the given parameters
	bool RequireRebind(ClientContext &context, optional_ptr<identifier_map_t<BoundParameterData>> values);
	bool IsCurrent(ClientContext &context) const;
	//! Fill in missing parameter values from user variables
	void PopulateMissingParameterValues(ClientContext &context, identifier_map_t<BoundParameterData> &values) const;
	//! Bind a set of values to the prepared statement data
	DUCKDB_API void Bind(ClientContext &context, const identifier_map_t<BoundParameterData> &values);
	//! Get the expected SQL Type of the bound parameter
	DUCKDB_API LogicalType GetType(const Identifier &identifier);
	//! Try to get the expected SQL Type of the bound parameter
	DUCKDB_API bool TryGetType(const Identifier &identifier, LogicalType &result);
};

class PreparedStatementEntry {
public:
	DUCKDB_API explicit PreparedStatementEntry(shared_ptr<PreparedStatementData> plan);

	shared_ptr<PreparedStatementData> plan;
	timestamp_tz_t prepare_time;
	bool from_sql = false;
	idx_t generic_plans = 0;
	idx_t custom_plans = 0;

public:
	DUCKDB_API void Replan(shared_ptr<PreparedStatementData> replanned);
	DUCKDB_API void MakeCustomPlanOf(shared_ptr<PreparedStatementEntry> statement);
	DUCKDB_API void CountExecution(bool planned);

private:
	shared_ptr<PreparedStatementEntry> custom_plan_of;
	bool unexecuted_replan = false;
};

DUCKDB_API bool CheckCatalogIdentity(ClientContext &context, const Identifier &catalog_name,
                                     StatementProperties::CatalogIdentity catalog_identity);

} // namespace duckdb
