//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_insert.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/planner/bound_constraint.hpp"
#include "iresearch/planner/stored_generated_column.hpp"

namespace duckdb {
struct CreateInfo;
class TableCatalogEntry;

class Index;

//! LogicalInsert represents an insertion of data into a base table
class LogicalInsert : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_INSERT;

public:
	LogicalInsert(TableCatalogEntry &table, TableIndex table_index);

	std::vector<std::vector<std::unique_ptr<Expression>>> insert_values;
	//! The expected types for the INSERT statement (obtained from the column types)
	std::vector<LogicalType> expected_types;
	//! The base table to insert into
	TableCatalogEntry &table;
	TableIndex table_index;
	//! if returning option is used, return actual chunk to projection
	bool return_chunk;
	//! The default statements used by the table
	std::vector<std::unique_ptr<Expression>> bound_defaults;
	//! The constraints used by the table
	std::vector<std::unique_ptr<BoundConstraint>> bound_constraints;
	std::vector<StoredGeneratedColumn> generated_columns;
	OnConflictAction action_type = OnConflictAction::THROW;
	irs::containers::NodeHashSet<column_t> on_conflict_filter;
	std::vector<PhysicalIndex> set_columns;
	bool replace_in_place = false;
	//! The columns the rows hold values for, if the server fills in the others (RemoteCapability::APPLY_DEFAULTS)
	std::vector<PhysicalIndex> columns;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

protected:
	std::vector<ColumnBinding> GetColumnBindings() override;
	void ResolveTypes() override;

	idx_t EstimateCardinality(ClientContext &context) override;
	std::vector<TableIndex> GetTableIndex() const override;
	std::string GetName() const override;

private:
	LogicalInsert(ClientContext &context, const std::unique_ptr<CreateInfo> table_info);
};
} // namespace duckdb
