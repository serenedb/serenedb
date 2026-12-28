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

struct LogicalPlanSQLExportField;

//! LogicalExpressionGet represents a scan operation over a set of
//! to-be-executed expressions
class LogicalExpressionGet : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_EXPRESSION_GET;

 public:
  LogicalExpressionGet(
    TableIndex table_index, std::vector<LogicalType> types,
    std::vector<std::vector<std::unique_ptr<Expression>>> expressions)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXPRESSION_GET),
      table_index(table_index),
      expr_types(std::move(types)),
      expressions(std::move(expressions)) {}

  //! The table index in the current bind context
  TableIndex table_index;
  //! The types of the expressions
  std::vector<LogicalType> expr_types;
  //! The set of expressions
  std::vector<std::vector<std::unique_ptr<Expression>>> expressions;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(table_index, expr_types.size());
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  idx_t EstimateCardinality(ClientContext& context) override {
    return expressions.size();
  }
  std::vector<TableIndex> GetTableIndex() const override;
  std::string GetName() const override;

 private:
  LogicalPlanVerificationResult<LogicalPlanSQLExportRelation> ExportSQLInput(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path,
    std::vector<LogicalPlanSQLExportField> fields);

 protected:
  void ResolveTypes() override {
    // types are resolved in the constructor
    this->types = expr_types;
  }
};

}  // namespace duckdb
