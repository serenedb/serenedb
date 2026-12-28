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

#include "iresearch/optimizer/filter_statistics.hpp"

#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

FilterStatisticsOptimizer::FilterStatisticsOptimizer(Optimizer& optimizer)
  : optimizer(optimizer) {}

static bool HasMultipleBindings(const Expression& expr) {
  irs::containers::FlatHashSet<TableIndex> bindings;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& ref) {
      if (ref.Depth() == 0) {
        bindings.insert(ref.Binding().table_index);
      }
    });
  return bindings.size() > 1;
}

bool FilterStatisticsOptimizer::HasMultiBindingFilter(
  const LogicalOperator& op) const {
  if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
    for (auto& expr : downCast<LogicalFilter>(op).expressions) {
      if (HasMultipleBindings(*expr)) {
        return true;
      }
    }
  }
  for (auto& child : op.children) {
    if (HasMultiBindingFilter(*child)) {
      return true;
    }
  }
  return false;
}

bool FilterStatisticsOptimizer::ContainsDelimJoin(
  const LogicalOperator& op) const {
  if (op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
    return true;
  }
  for (auto& child : op.children) {
    if (ContainsDelimJoin(*child)) {
      return true;
    }
  }
  return false;
}

void FilterStatisticsOptimizer::Optimize(
  std::unique_ptr<LogicalOperator>& plan) {
  if (ContainsDelimJoin(*plan) || !HasMultiBindingFilter(*plan)) {
    return;
  }

  bool filter_bindings_changed = false;
  optimizer.RunOptimizer(OptimizerType::STATISTICS_PROPAGATION, [&] {
    StatisticsPropagator propagator(
      optimizer, plan, StatisticsPropagationMode::FILTER_SIMPLIFICATION);
    propagator.PropagateStatistics(plan);
    filter_bindings_changed = propagator.FilterBindingsChanged();
  });
  if (!filter_bindings_changed) {
    return;
  }

  optimizer.RunOptimizer(OptimizerType::FILTER_PUSHDOWN, [&] {
    FilterPushdown filter_pushdown(optimizer);
    irs::containers::FlatHashSet<TableIndex> top_bindings;
    filter_pushdown.CheckMarkToSemi(*plan, top_bindings);
    plan = filter_pushdown.Rewrite(std::move(plan));
  });
}

}  // namespace duckdb
