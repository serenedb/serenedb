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

#include "server/optimizer/filter_statistics.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery_value.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

FilterStatisticsOptimizer::FilterStatisticsOptimizer(Optimizer& optimizer,
                                                     bool compares_lookup)
  : optimizer(optimizer), compares_lookup(compares_lookup) {}

bool FilterStatisticsOptimizer::ComparesLookup(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(op, [](const LogicalOperator& op) {
    return op.type == LogicalOperatorType::LOGICAL_FILTER &&
           downCast<LogicalFilter>(op).compares_lookup;
  });
}

static void CollectSubqueries(const LogicalOperator& plan,
                              SubqueryValue::table_set_t& subqueries) {
  LogicalOperatorVisitor::EnumerateOperators(
    plan, [&](const LogicalOperator& op) {
      if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
          downCast<LogicalComparisonJoin>(op).computes_value_above) {
        for (auto& column : op.children[1]->GetColumnBindings()) {
          subqueries.insert(column.table_index);
        }
      }
    });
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
        (!SubqueryValue::CanThrow(value) &&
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
  const LogicalOperator& plan, const SubqueryValue::table_set_t& subqueries) {
  return LogicalOperatorVisitor::AnyOperator(
    plan, [&](const LogicalOperator& op) {
      return SelectsAggregates(op, subqueries) ||
             (op.type == LogicalOperatorType::LOGICAL_FILTER &&
              absl::c_any_of(op.expressions,
                             [&](const std::unique_ptr<Expression>& condition) {
                               return SubqueryValue::ReadsSeveralTables(
                                 *condition, subqueries);
                             }));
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
    irs::containers::FlatHashSet<TableIndex> top_bindings;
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
          can_throw = can_throw || SubqueryValue::CanThrow(value);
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
