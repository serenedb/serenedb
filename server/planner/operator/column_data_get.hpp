//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_column_data_get.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/execution/collection/column_data_collection.hpp"
#include "server/planner/operator/operator.hpp"
#include "iresearch/utils/memory/optionally_owned_ptr.hpp"

namespace duckdb {

class ManagedResultSet;

//! LogicalColumnDataGet represents a scan operation from a ColumnDataCollection
class LogicalColumnDataGet : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_CHUNK_GET;

public:
	LogicalColumnDataGet(TableIndex table_index, std::vector<LogicalType> types,
	                     std::unique_ptr<ColumnDataCollection> collection);
	LogicalColumnDataGet(TableIndex table_index, std::vector<LogicalType> types, ColumnDataCollection &to_scan);
	LogicalColumnDataGet(TableIndex table_index, std::vector<LogicalType> types,
	                     optionally_owned_ptr<ColumnDataCollection> to_scan);

	//! The table index in the current bind context
	TableIndex table_index;
	//! The types of the chunk
	std::vector<LogicalType> chunk_types;
	//! Column ids that are scanned from the collection
	std::vector<column_t> column_ids;
	//! (optionally owned) column data collection
	optionally_owned_ptr<ColumnDataCollection> collection;

public:
	void SetColumnIds(std::vector<column_t> column_ids);
	const std::vector<column_t> &GetColumnIds() const;
	std::vector<ColumnBinding> GetColumnBindings() override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	std::vector<TableIndex> GetTableIndex() const override;
	std::string GetName() const override;

protected:
	void ResolveTypes() override {
		types.clear();
		types.reserve(column_ids.size());
		for (auto column_id : column_ids) {
			D_ASSERT(column_id < chunk_types.size());
			types.push_back(chunk_types[column_id]);
		}
	}
};
} // namespace duckdb
