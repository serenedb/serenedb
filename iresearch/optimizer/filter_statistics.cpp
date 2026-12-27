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

#include <optional>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

FilterStatisticsOptimizer::FilterStatisticsOptimizer(Optimizer& optimizer)
  : optimizer(optimizer) {}

using table_set_t = irs::containers::FlatHashSet<TableIndex>;

static void CollectComputedValues(const LogicalOperator& op,
                                  table_set_t& values) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      downCast<LogicalComparisonJoin>(op).computes_value_above) {
    for (auto& binding : op.children[1]->GetColumnBindings()) {
      values.insert(binding.table_index);
    }
  }
  for (auto& child : op.children) {
    CollectComputedValues(*child, values);
  }
}

static bool CombinesConditions(const Expression& expr) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::COMPARE_BETWEEN:
    case ExpressionType::COMPARE_IN:
    case ExpressionType::CONJUNCTION_AND:
    case ExpressionType::CONJUNCTION_OR:
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL:
    case ExpressionType::OPERATOR_NOT:
      return true;
    default:
      return BoundComparisonExpression::IsComparison(expr);
  }
}

static void CollectTables(const Expression& expr, const table_set_t& values,
                          table_set_t& tables) {
  if (CombinesConditions(expr)) {
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
      CollectTables(child, values, tables);
    });
    return;
  }
  table_set_t read_tables;
  std::optional<TableIndex> value;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& ref) {
      if (ref.Depth() != 0) {
        return;
      }
      const auto table = ref.Binding().table_index;
      read_tables.insert(table);
      if (values.contains(table)) {
        value = table;
      }
    });
  if (value) {
    tables.insert(*value);
  } else {
    tables.insert(read_tables.begin(), read_tables.end());
  }
}

static bool HasMultiBindingFilter(const LogicalOperator& op,
                                  const table_set_t& values) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_FILTER &&
      absl::c_any_of(op.expressions,
                     [&](const std::unique_ptr<Expression>& condition) {
                       table_set_t tables;
                       CollectTables(*condition, values, tables);
                       return tables.size() > 1;
                     })) {
    return true;
  }
  return absl::c_any_of(op.children, [&](const auto& child) {
    return HasMultiBindingFilter(*child, values);
  });
}

void FilterStatisticsOptimizer::Optimize(
  std::unique_ptr<LogicalOperator>& plan) {
  table_set_t values;
  CollectComputedValues(*plan, values);
  if (!HasMultiBindingFilter(*plan, values)) {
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
