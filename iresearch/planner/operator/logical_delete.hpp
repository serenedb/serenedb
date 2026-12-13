//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_delete.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/row_id_handling.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/bound_constraint.hpp"

namespace duckdb {
struct CreateInfo;
class TableCatalogEntry;

class LogicalDelete : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_DELETE;

public:
	explicit LogicalDelete(TableCatalogEntry &table, TableIndex table_index);

	TableCatalogEntry &table;
	TableIndex table_index;
	bool return_chunk;
	vector<idx_t> return_columns;
	vector<column_t> returning_virtual_columns;
	vector<unique_ptr<BoundConstraint>> bound_constraints;
	//! True iff this LogicalDelete originated from a TRUNCATE TABLE statement.
	//! Catalogs may dispatch to a fast-path truncate operator instead of the
	//! per-row delete path. TRUNCATE has different transactional semantics
	//! than DELETE and must remain distinguishable through planning.
	bool is_truncate = false;
	vector<idx_t> truncate_group;
	RowIdHandling row_id_handling = RowIdHandling::ASSUME_UNIQUE;

public:
	void Serialize(Serializer &serializer) const override;
	static unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	idx_t EstimateCardinality(ClientContext &context) override;
	vector<TableIndex> GetTableIndex() const override;
	string GetName() const override;

protected:
	vector<ColumnBinding> GetColumnBindings() override;
	void ResolveTypes() override;

private:
	LogicalDelete(ClientContext &context, const unique_ptr<CreateInfo> &table_info);
};
} // namespace duckdb
