////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/utils/memory/optionally_owned_ptr.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

//! LogicalColumnDataGet represents a scan operation from a ColumnDataCollection
class LogicalColumnDataGet : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_CHUNK_GET;

 public:
  LogicalColumnDataGet(TableIndex table_index, std::vector<LogicalType> types,
                       std::unique_ptr<ColumnDataCollection> collection);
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
  const std::vector<column_t>& GetColumnIds() const { return column_ids; }
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(table_index, column_ids.size());
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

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

}  // namespace duckdb
