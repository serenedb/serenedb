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

//! LogicalUnconditionalJoin represents a join between two relations
//! where the join condition is implicit (cross product, position, etc.)
class LogicalUnconditionalJoin : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_INVALID;

 public:
  explicit LogicalUnconditionalJoin(LogicalOperatorType logical_type)
    : LogicalOperator(logical_type) {}

 public:
  LogicalUnconditionalJoin(LogicalOperatorType logical_type,
                           std::unique_ptr<LogicalOperator> left,
                           std::unique_ptr<LogicalOperator> right);

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }

 protected:
  void ResolveTypes() override;
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
  void DeriveColumnBindings(std::vector<ColumnBinding>& bindings) override;
};

}  // namespace duckdb
