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

#include "iresearch/types/statistics/base.hpp"
#include "server/planner/bound_query_node.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/range_split.hpp"

namespace duckdb {

//! LogicalOrder represents an ORDER BY clause, sorting the data
class LogicalOrder : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_ORDER_BY;

 public:
  explicit LogicalOrder(std::vector<BoundOrderByNode> orders)
    : LogicalOperator(LogicalOperatorType::LOGICAL_ORDER_BY),
      orders(std::move(orders)) {}

  std::vector<BoundOrderByNode> orders;
  std::vector<ProjectionIndex> projection_map;
  std::optional<RangeSplit> split;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }

  bool HasProjectionMap() const override { return !projection_map.empty(); }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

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
