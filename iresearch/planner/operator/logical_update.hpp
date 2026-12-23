//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/bound_constraint.hpp"
#include "iresearch/planner/stored_generated_column.hpp"
#include "iresearch/common/index_map.hpp"
#include "iresearch/common/enums/row_id_handling.hpp"

namespace duckdb {
struct CreateInfo;
class TableCatalogEntry;
class LogicalGet;
class LogicalProjection;

class LogicalUpdate : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_UPDATE;

public:
	explicit LogicalUpdate(TableCatalogEntry &table);

	//! The base table to update
	TableCatalogEntry &table;
	//! projection index
	TableIndex table_index;
	//! if returning option is used, or transition tables are captured, return the update chunk
	bool return_chunk;
	//! if set, the operator also emits the pre-update (OLD) row image after the NEW image
	bool capture_old_rows = false;
	//! input-chunk index of each captured OLD physical column, in physical table order (only when capture_old_rows)
	std::vector<idx_t> old_row_columns;
	std::vector<PhysicalIndex> columns;
	std::vector<std::unique_ptr<Expression>> bound_defaults;
	std::vector<std::unique_ptr<BoundConstraint>> bound_constraints;
	std::vector<StoredGeneratedColumn> generated_columns;
	bool update_is_del_and_insert;
	//! how to handle a target row-id appearing more than once in the input (e.g. UPDATE ... FROM): keep the
	//! lock-free path (ASSUME_UNIQUE), deduplicate keeping the first match (KEEP_FIRST), or error (ERROR)
	RowIdHandling row_id_handling = RowIdHandling::ASSUME_UNIQUE;
	idx_t update_column_count = 0;
	//! the positions in columns of the columns a DELETE + INSERT update sets whose previous values it reads
	std::vector<idx_t> old_value_positions;
	//! for each of those, the input-chunk index of the previous value that the scan reads, or DConstants::INVALID_INDEX
	//! when the scan does not read the column and the update fetches the previous value by row id
	std::vector<idx_t> old_value_inputs;
	//! if set, the DELETE + INSERT updates in place the rows whose indexed values it leaves unchanged
	bool in_place_unchanged_rows = false;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	idx_t EstimateCardinality(ClientContext &context) override;
	std::string GetName() const override;

	bool Assigns(PhysicalIndex column) const;

	DUCKDB_API static void BindExtraColumns(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj,
	                                        LogicalUpdate &update, const physical_index_set_t &bound_columns,
	                                        bool reuse_projected_columns = false);
	DUCKDB_API static void BindAllColumns(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj,
	                                      LogicalUpdate &update, bool reuse_projected_columns = false);

	static void RewriteInPlaceUpdates(LogicalOperator &update_op);

protected:
	std::vector<ColumnBinding> GetColumnBindings() override;
	void ResolveTypes() override;

private:
	LogicalUpdate(ClientContext &context, const std::unique_ptr<CreateInfo> &table_info);
};
} // namespace duckdb
