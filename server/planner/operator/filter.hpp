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

//! LogicalFilter represents a filter operation (e.g. WHERE or HAVING clause)
class LogicalFilter : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_FILTER;

 public:
  explicit LogicalFilter(std::unique_ptr<Expression> expression);
  LogicalFilter() : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER) {}
  LogicalFilter(std::unique_ptr<Expression> expression,
                std::unique_ptr<LogicalOperator> child);
  LogicalFilter(std::vector<std::unique_ptr<Expression>> predicates,
                std::unique_ptr<LogicalOperator> child);

  std::vector<ProjectionIndex> projection_map;
  bool compares_lookup = false;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }

  bool HasProjectionMap() const override { return !projection_map.empty(); }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  bool SplitPredicates() { return SplitPredicates(expressions); }
  //! Splits up the predicates of the LogicalFilter into a set of predicates
  //! separated by AND Returns whether or not any splits were made
  static bool SplitPredicates(
    std::vector<std::unique_ptr<Expression>>& expressions);
  static std::unique_ptr<LogicalOperator> SelectColumns(
    std::unique_ptr<LogicalOperator> op,
    const std::vector<ColumnBinding>& columns);
  static void AddCondition(std::unique_ptr<LogicalOperator>& op,
                           std::unique_ptr<Expression> condition);

 protected:
  void ResolveTypes() override {
    types = MapTypes(children[0]->types, projection_map);
  }
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
  void DeriveColumnBindings(std::vector<ColumnBinding>& bindings) override;
};

}  // namespace duckdb
