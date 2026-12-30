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

//! LogicalUnnest represents the logical UNNEST operator.
class LogicalUnnest : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_UNNEST;

 public:
  explicit LogicalUnnest(TableIndex unnest_index)
    : LogicalOperator(LogicalOperatorType::LOGICAL_UNNEST),
      unnest_index(unnest_index) {}

  TableIndex unnest_index;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }
  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  std::vector<TableIndex> GetTableIndex() const override;
  std::string GetName() const override;

 protected:
  void ResolveTypes() override;
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
  void DeriveColumnBindings(std::vector<ColumnBinding>& bindings) override;
};

}  // namespace duckdb
