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

#include <absl/algorithm/container.h>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/subquery/computed_values.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

FilterStatisticsOptimizer::FilterStatisticsOptimizer(Optimizer& optimizer,
                                                     bool compares_lookup)
  : optimizer(optimizer), compares_lookup(compares_lookup) {}

bool FilterStatisticsOptimizer::ComparesLookup(const LogicalOperator& op) {
  StackDepth::Check();
  return (op.type == LogicalOperatorType::LOGICAL_FILTER &&
          downCast<LogicalFilter>(op).compares_lookup) ||
         absl::c_any_of(op.children, [](const auto& child) {
           return ComparesLookup(*child);
         });
}

static bool HasMultiBindingFilter(const LogicalOperator& op,
                                  const ComputedValues& values) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_FILTER &&
      absl::c_any_of(
        op.expressions, [&](const std::unique_ptr<Expression>& condition) {
          return values.CombinedWithTables(*condition, *op.children[0]);
        })) {
    return true;
  }
  return absl::c_any_of(op.children, [&](const auto& child) {
    return HasMultiBindingFilter(*child, values);
  });
}

void FilterStatisticsOptimizer::Optimize(
  std::unique_ptr<LogicalOperator>& plan) {
  ComputedValues values(optimizer.rewriter);
  values.Collect(*plan);
  if (!compares_lookup && !HasMultiBindingFilter(*plan, values)) {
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
    irs::containers::NodeHashSet<TableIndex> top_bindings;
    filter_pushdown.CheckMarkToSemi(*plan, top_bindings);
    plan = filter_pushdown.Rewrite(std::move(plan));
  });
}

}  // namespace duckdb
