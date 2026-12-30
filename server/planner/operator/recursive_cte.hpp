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

#include "server/planner/binder.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalRecursiveCTE : public LogicalCTE {
  LogicalRecursiveCTE()
    : LogicalCTE(LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {}

 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_RECURSIVE_CTE;

 public:
  LogicalRecursiveCTE(Identifier ctename_p, TableIndex table_index,
                      idx_t column_count, bool union_all,
                      std::vector<std::unique_ptr<Expression>> key_targets,
                      std::unique_ptr<LogicalOperator> top,
                      std::unique_ptr<LogicalOperator> bottom)
    : LogicalCTE(std::move(ctename_p), table_index, column_count,
                 std::move(top), std::move(bottom),
                 LogicalOperatorType::LOGICAL_RECURSIVE_CTE),
      union_all(union_all),
      key_targets(std::move(key_targets)) {}

  bool union_all;
  // Flag if recurring table is referenced, if not we do not copy ht into
  // ColumnDataCollection
  bool ref_recurring;
  std::vector<std::unique_ptr<Expression>> key_targets;
  std::vector<std::unique_ptr<Expression>> payload_aggregates;
  std::vector<LogicalType> internal_types;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(table_index, column_count);
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  std::string GetName() const override;

 private:
  friend class LogicalPlanSQLExportContext;
  LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
  ExportSQLDefinition(LogicalPlanSQLExportContext& context,
                      const LogicalPlanVerificationPath& path,
                      const Identifier& name);

 protected:
  void ResolveTypes() override;
};

}  // namespace duckdb
