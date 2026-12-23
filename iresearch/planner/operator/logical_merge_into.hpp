//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_merge_into.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/common/enums/merge_action_type.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/planner/bound_constraint.hpp"
#include "iresearch/planner/stored_generated_column.hpp"

namespace duckdb {
struct CreateInfo;
class TableCatalogEntry;
class LogicalGet;
class LogicalProjection;

class BoundMergeIntoAction {
public:
	//! The merge action type
	MergeActionType action_type;
	//! Condition - or NULL if this should always be performed for the given action
	std::unique_ptr<Expression> condition;
	//! The set of referenced physical columns (for UPDATE)
	std::vector<PhysicalIndex> columns;
	//! Set of expressions for INSERT or UPDATE
	std::vector<std::unique_ptr<Expression>> expressions;
	//! Whether or not an UPDATE is a DELETE + INSERT
	bool update_is_del_and_insert = false;
	idx_t update_column_count = 0;
	//! The positions in columns of the columns a DELETE + INSERT update sets whose previous values it reads
	std::vector<idx_t> old_value_positions;
	//! For each of those, the input-chunk index of the previous value that the scan reads, or DConstants::INVALID_INDEX
	//! when the scan does not read the column and the update fetches the previous value by row id
	std::vector<idx_t> old_value_inputs;
	//! Whether a DELETE + INSERT update updates in place the rows whose indexed values it leaves unchanged
	bool in_place_unchanged_rows = false;
	bool on_conflict_update = false;

	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<BoundMergeIntoAction> Deserialize(Deserializer &deserializer);
};

class LogicalMergeInto : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_MERGE_INTO;

public:
	explicit LogicalMergeInto(TableCatalogEntry &table);

	//! The base table to merge into
	TableCatalogEntry &table;
	//! projection index
	TableIndex table_index;
	std::vector<std::unique_ptr<Expression>> bound_defaults;
	idx_t row_id_start;
	optional_idx source_marker;
	//! Bound constraints
	std::vector<std::unique_ptr<BoundConstraint>> bound_constraints;
	std::vector<StoredGeneratedColumn> generated_columns;
	//! Whether or not to return the input data
	bool return_chunk = false;
	//! For DELETE with RETURNING: maps storage_idx -> input chunk position
	//! Used to pass columns through instead of fetching by row ID
	std::vector<idx_t> delete_return_columns;

	std::map<MergeActionCondition, std::vector<std::unique_ptr<BoundMergeIntoAction>>> actions;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	idx_t EstimateCardinality(ClientContext &context) override;
	std::vector<TableIndex> GetTableIndex() const override;

protected:
	std::vector<ColumnBinding> GetColumnBindings() override;
	void ResolveTypes() override;

private:
	LogicalMergeInto(ClientContext &context, const std::unique_ptr<CreateInfo> &table_info);
};

} // namespace duckdb
