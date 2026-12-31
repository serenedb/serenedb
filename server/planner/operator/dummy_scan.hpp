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

#include "server/planner/operator/operator.hpp"

namespace duckdb {

//! LogicalDummyScan represents a dummy scan returning a single row
class LogicalDummyScan : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_DUMMY_SCAN;

 public:
  explicit LogicalDummyScan(TableIndex table_index)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DUMMY_SCAN),
      table_index(table_index) {}

  TableIndex table_index;

 public:
  std::vector<ColumnBinding> GetColumnBindings() final {
    return {ColumnBinding(table_index, ProjectionIndex(0))};
  }
  idx_t EstimateCardinality(ClientContext& context) override { return 1; }
  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }

 protected:
  void ResolveTypes() override {
    if (types.empty()) {
      types.emplace_back(LogicalType::INTEGER);
    }
  }
};

}  // namespace duckdb
