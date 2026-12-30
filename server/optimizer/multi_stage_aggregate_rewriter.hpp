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

#include "server/function/aggregate_function.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Optimizer;
class BaseStatistics;
class BoundAggregateExpression;
class LogicalAggregate;

//! Rewrites aggregates that require multiple aggregate stages. Compatible
//! branches share their input through a CTE and are joined on the original
//! group keys.
class MultiStageAggregateRewriter : public LogicalOperatorVisitor {
 public:
  MultiStageAggregateRewriter(
    Optimizer& optimizer_p, AggregateRewritePolicy policy_p,
    bool rewrite_distinct_p = false,
    optional_ptr<const column_binding_map_t<std::unique_ptr<BaseStatistics>>>
      statistics_p = nullptr)
    : optimizer(optimizer_p),
      policy(policy_p),
      rewrite_distinct(rewrite_distinct_p),
      statistics(statistics_p) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;
  bool WasChanged() const { return changed; }

 private:
  bool TryRewrite(std::unique_ptr<LogicalOperator>& op);
  bool ShouldRewrite(const BoundAggregateExpression& aggregate,
                     const LogicalAggregate& op) const;
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

 private:
  Optimizer& optimizer;
  AggregateRewritePolicy policy;
  bool rewrite_distinct;
  bool changed = false;
  optional_ptr<const column_binding_map_t<std::unique_ptr<BaseStatistics>>>
    statistics;
  column_binding_map_t<ColumnBinding> replacement_map;
};

}  // namespace duckdb
