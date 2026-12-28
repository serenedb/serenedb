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
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/subquery_value.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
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

static void CollectSubqueries(const LogicalOperator& op,
                              SubqueryValue::table_set_t& subqueries) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      downCast<LogicalComparisonJoin>(op).computes_value_above) {
    for (auto& column : op.children[1]->GetColumnBindings()) {
      subqueries.insert(column.table_index);
    }
  }
  for (auto& child : op.children) {
    CollectSubqueries(*child, subqueries);
  }
}

static bool IsAggregateResult(const LogicalOperator& op,
                              const ColumnBinding column) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return column.table_index ==
             downCast<LogicalAggregate>(op).aggregate_index;
    case LogicalOperatorType::LOGICAL_FILTER:
      return IsAggregateResult(*op.children[0], column);
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      if (column.table_index != downCast<LogicalProjection>(op).table_index) {
        return false;
      }
      auto& expr = *op.expressions[column.column_index];
      return !expr.CanThrow() &&
             ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
               expr, [&](const BoundColumnRefExpression& input) {
                 return IsAggregateResult(*op.children[0], input.Binding());
               });
    }
    default:
      return false;
  }
}

static bool ComputationCanThrow(const Expression& value) {
  return ExpressionIterator::AnyChild(value, [](const Expression& computation) {
    return computation.CanThrow();
  });
}

static bool SelectsAggregates(const LogicalOperator& op,
                              const SubqueryValue::table_set_t& subqueries) {
  auto& input =
    op.type == LogicalOperatorType::LOGICAL_FILTER ? *op.children[0] : op;
  if (input.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(input);
  if (!join.computes_value_above || join.join_type != JoinType::INNER) {
    return false;
  }
  const auto selects_aggregate = [&](const Expression& condition) {
    if (SubqueryValue::ReadsSeveralTables(condition, subqueries)) {
      return false;
    }
    bool result = false;
    SubqueryValue::Visit(condition, [&](const Expression& value) {
      result =
        result ||
        (!ComputationCanThrow(value) &&
         ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
           value, [&](const BoundColumnRefExpression& column) {
             return IsAggregateResult(*join.children[1], column.Binding());
           }));
    });
    return result;
  };
  if (&input != &op) {
    return absl::c_any_of(op.expressions,
                          [&](const std::unique_ptr<Expression>& condition) {
                            return selects_aggregate(*condition);
                          });
  }
  return absl::c_any_of(join.conditions, [&](const JoinCondition& condition) {
    return !condition.IsComparison() &&
           selects_aggregate(condition.GetJoinExpression());
  });
}

static bool HasMultiBindingFilter(
  const LogicalOperator& op, const SubqueryValue::table_set_t& subqueries) {
  StackDepth::Check();
  if (SelectsAggregates(op, subqueries) ||
      (op.type == LogicalOperatorType::LOGICAL_FILTER &&
       absl::c_any_of(
         op.expressions, [&](const std::unique_ptr<Expression>& condition) {
           return SubqueryValue::ReadsSeveralTables(*condition, subqueries);
         }))) {
    return true;
  }
  return absl::c_any_of(op.children, [&](const auto& child) {
    return HasMultiBindingFilter(*child, subqueries);
  });
}

void FilterStatisticsOptimizer::Optimize(
  std::unique_ptr<LogicalOperator>& plan) {
  SubqueryValue::table_set_t subqueries;
  CollectSubqueries(*plan, subqueries);
  if (!compares_lookup && !HasMultiBindingFilter(*plan, subqueries)) {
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

static void UnwrapValues(std::unique_ptr<Expression>& expr) {
  if (SubqueryValue::IsValue(*expr)) {
    expr = SubqueryValue::Unwrap(*expr);
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [](std::unique_ptr<Expression>& child) { UnwrapValues(child); });
}

void FilterStatisticsOptimizer::UnwrapJoinConditions(LogicalOperator& op) {
  StackDepth::Check();
  for (auto& child : op.children) {
    UnwrapJoinConditions(*child);
  }
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  if (join.join_type != JoinType::INNER) {
    return;
  }
  LogicalFilter unwrapped;
  std::vector<JoinCondition> conditions;
  for (auto& condition : join.conditions) {
    bool has_value = false;
    bool can_throw = false;
    if (!condition.IsComparison()) {
      SubqueryValue::Visit(
        condition.GetJoinExpression(), [&](const Expression& value) {
          has_value = true;
          can_throw = can_throw || ComputationCanThrow(value);
        });
    }
    if (!has_value || can_throw) {
      conditions.push_back(std::move(condition));
      continue;
    }
    auto& expr = condition.JoinExpressionReference();
    UnwrapValues(expr);
    unwrapped.expressions.push_back(std::move(expr));
  }
  join.conditions = std::move(conditions);
  if (unwrapped.expressions.empty()) {
    return;
  }
  optimizer.rewriter.VisitOperator(unwrapped);
  unwrapped.SplitPredicates();
  LogicalComparisonJoin::ExtractJoinConditions(
    optimizer.context, join.join_type, JoinRefType::REGULAR, join.children[0],
    join.children[1], unwrapped.expressions, join.conditions);
}

}  // namespace duckdb
