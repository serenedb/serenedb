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

#include <span>

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalSetOperation : public LogicalOperator {
  LogicalSetOperation(TableIndex table_index, idx_t column_count,
                      LogicalOperatorType type, bool setop_all,
                      bool allow_out_of_order)
    : LogicalOperator(type),
      setop_all(setop_all),
      allow_out_of_order(allow_out_of_order),
      table_index(table_index),
      column_count(column_count) {}

 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_INVALID;

 public:
  LogicalSetOperation(TableIndex table_index, idx_t column_count,
                      std::unique_ptr<LogicalOperator> top,
                      std::unique_ptr<LogicalOperator> bottom,
                      LogicalOperatorType type, bool setop_all,
                      bool allow_out_of_order = true);
  LogicalSetOperation(TableIndex table_index, idx_t column_count,
                      std::vector<std::unique_ptr<LogicalOperator>> children,
                      LogicalOperatorType type, bool setop_all,
                      bool allow_out_of_order = true);
  bool setop_all;
  //! Whether or not UNION statements can be executed out of order
  bool allow_out_of_order;
  TableIndex table_index;
  idx_t column_count;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(table_index, column_count);
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }

  bool AgreesOnEqualRows(ClientContext& context, const Expression& condition);

 protected:
  void ResolveTypes() override { types = children[0]->types; }
};

bool AgreesOnEqualArgument(ClientContext& context, const Expression& expr,
                           const LogicalType& type);

bool AgreesOnEqualValues(ClientContext& context, const Expression& expr,
                         std::span<const LogicalType> columns);

}  // namespace duckdb
