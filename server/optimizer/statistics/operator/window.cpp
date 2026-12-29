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

#include "server/planner/expression/window.hpp"

#include <algorithm>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/operator/window.hpp"

namespace duckdb {
namespace {

bool CountsRows(const BoundWindowExpression& expr) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::WINDOW_ROW_NUMBER:
    case ExpressionType::WINDOW_RANK:
    case ExpressionType::WINDOW_RANK_DENSE:
      return true;
    default:
      return false;
  }
}

}  // namespace

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalWindow& window, std::unique_ptr<LogicalOperator>& node_ptr) {
  // first propagate to the child
  node_stats = PropagateStatistics(window.children[0]);

  window.never_null_inputs.clear();
  for (auto& binding : window.children[0]->GetColumnBindings()) {
    const auto stats = statistics_map.find(binding);
    if (stats != statistics_map.end() && stats->second &&
        !stats->second->CanHaveNull()) {
      window.never_null_inputs.insert(binding);
    }
  }

  // then propagate to each of the order expressions
  for (idx_t i = 0; i < window.expressions.size(); i++) {
    auto& over_expr = downCast<BoundWindowExpression>(*window.expressions[i]);
    if (CountsRows(over_expr) && node_stats &&
        node_stats->has_max_cardinality) {
      auto stats = NumericStats::CreateEmpty(over_expr.GetReturnType());
      NumericStats::SetMin(stats, Value::BIGINT(1));
      NumericStats::SetMax(stats,
                           Value::BIGINT(NumericCast<int64_t>(
                             std::max<idx_t>(node_stats->max_cardinality, 1))));
      stats.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
      statistics_map[ColumnBinding(window.window_index, ProjectionIndex(i))] =
        stats.ToUnique();
    }
    over_expr.PartitionsStatsMutable().clear();
    for (auto& expr : over_expr.PartitionsMutable()) {
      over_expr.PartitionsStatsMutable().push_back(PropagateExpression(expr));
    }
    for (auto& bound_order : over_expr.OrderByMutable()) {
      bound_order.stats = PropagateExpression(bound_order.expression);
    }

    over_expr.ExprStatsMutable().clear();
    if (over_expr.StartExpr()) {
      over_expr.ExprStatsMutable().push_back(
        PropagateExpression(over_expr.StartExprMutable()));
    } else {
      over_expr.ExprStatsMutable().push_back(nullptr);
    }

    if (over_expr.EndExpr()) {
      over_expr.ExprStatsMutable().push_back(
        PropagateExpression(over_expr.EndExprMutable()));
    } else {
      over_expr.ExprStatsMutable().push_back(nullptr);
    }

    for (auto& bound_order : over_expr.ArgOrdersMutable()) {
      bound_order.stats = PropagateExpression(bound_order.expression);
    }

    // Aggregate window functions need their statistics callback invoked so that
    // stats-dependent aggregates such as bitstring_agg receive their required
    // statistics.
    if (over_expr.AggregateFunction()) {
      auto& agg_children = over_expr.GetChildrenMutable();
      std::vector<BaseStatistics> child_stats;
      child_stats.reserve(agg_children.size());
      for (auto& child : agg_children) {
        auto stat = PropagateExpression(child);
        if (!stat) {
          child_stats.push_back(
            BaseStatistics::CreateUnknown(child->GetReturnType()));
        } else {
          child_stats.push_back(stat->Copy());
        }
      }
      auto& aggregate = *over_expr.AggregateFunctionMutable();
      if (aggregate.GetCallbacks().HasStatisticsCallback()) {
        AggregateStatisticsInput input(over_expr.BindInfo(), child_stats,
                                       node_stats.get());
        const idx_t child_count = agg_children.size();
        // The callback takes a BoundAggregateExpression; a window aggregate has
        // none, so synthesise one over the same function and children.
        // Callbacks may rewrite both (count replaces itself with count_star and
        // drops its children), so write both back.
        BoundAggregateExpression synthetic(
          aggregate, std::move(agg_children), nullptr, nullptr,
          over_expr.Distinct() ? AggregateType::DISTINCT
                               : AggregateType::NON_DISTINCT);
        aggregate.GetCallbacks().GetStatisticsCallback()(context, synthetic,
                                                         input);
        agg_children = std::move(synthetic.GetChildrenMutable());
        aggregate = synthetic.FunctionMutable();
        removed_expressions |= agg_children.size() < child_count;
      }
    }
  }
  return std::move(node_stats);
}

}  // namespace duckdb
