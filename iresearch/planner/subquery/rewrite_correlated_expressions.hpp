////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"

namespace duckdb {

struct CorrelatedAggregateReplacement {
  ColumnBinding marker;
  ColumnBinding empty_result;
};

//! Rewrites correlated expressions through converted algebra, stopping at
//! unconverted dependent-join children.
class RewriteCorrelatedExpressions : public LogicalOperatorVisitor {
 public:
  static void Rewrite(LogicalOperator& op,
                      column_binding_map_t<ColumnBinding> current_binding_map,
                      column_binding_map_t<ColumnBinding>& correlated_aliases);
  static void RewriteJoinOperands(
    LogicalComparisonJoin& join,
    column_binding_map_t<ColumnBinding> left_binding_map,
    column_binding_map_t<ColumnBinding> right_binding_map,
    column_binding_map_t<ColumnBinding>& correlated_aliases);

 private:
  RewriteCorrelatedExpressions(
    column_binding_map_t<ColumnBinding> current_binding_map,
    column_binding_map_t<ColumnBinding>& correlated_aliases);
  void RegisterCorrelatedBinding(const ColumnBinding& source_binding,
                                 const ColumnBinding& target_binding);
  void VisitOperator(LogicalOperator& op) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

  column_binding_map_t<ColumnBinding> current_binding_map;
  column_binding_map_t<ColumnBinding>& correlated_aliases;
};

//! Replaces the NULLs introduced for missing aggregate groups with the
//! aggregate's actual empty-input result.
class RewriteCorrelatedAggregates : public LogicalOperatorVisitor {
 public:
  static void Rewrite(
    LogicalOperator& op,
    column_binding_map_t<CorrelatedAggregateReplacement>& replacement_map);

 private:
  explicit RewriteCorrelatedAggregates(
    column_binding_map_t<CorrelatedAggregateReplacement>& replacement_map);
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  column_binding_map_t<CorrelatedAggregateReplacement>& replacement_map;
};

}  // namespace duckdb
