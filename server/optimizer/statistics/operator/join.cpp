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

#include "server/planner/operator/join.hpp"

#include "iresearch/types/hugeint.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_nullability.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/positional_join.hpp"

namespace duckdb {

static constexpr double MAX_KEPT_SHARE_OF_RANGE = 1.0 / 3;
static constexpr double MAX_KEPT_SHARE_OF_SEARCHED_RANGE = 0.75;

bool StatisticsPropagator::HandleJoinNeverMatches(
  LogicalJoin& join, std::unique_ptr<LogicalOperator>& node_ptr) {
  if (join.HasVolatileExpressions()) {
    return false;
  }
  switch (join.join_type) {
    case JoinType::RIGHT_SEMI:
    case JoinType::SEMI:
    case JoinType::INNER:
      // semi or inner join on false; entire node can be pruned
      ReplaceWithEmptyResult(node_ptr);
      return true;
    case JoinType::RIGHT_ANTI:
    case JoinType::ANTI: {
      const auto columns = join.GetColumnBindings();
      if (join.join_type == JoinType::RIGHT_ANTI) {
        std::swap(join.children[0], join.children[1]);
      }
      // If the filter is always false or Null, just return the left child.
      node_ptr =
        LogicalFilter::SelectColumns(std::move(join.children[0]), columns);
      types_resolved = false;
      return true;
    }
    case JoinType::LEFT:
    case JoinType::RIGHT: {
      auto& child = join.children[join.join_type == JoinType::LEFT ? 1 : 0];
      ReplaceWithEmptyResult(child);
      // Every output value from the pruned side is a typed NULL.
      auto& empty = downCast<LogicalEmptyResult>(*child);
      for (idx_t i = 0; i < empty.bindings.size(); i++) {
        statistics_map[empty.bindings[i]] =
          BaseStatistics::FromConstant(Value(empty.return_types[i])).ToUnique();
      }
      return true;
    }
    default:
      // other join types: can't do much meaningful with this information
      // full outer join requires both sides anyway; we can skip the execution
      // of the actual join, but eh mark/single join requires knowing if the rhs
      // has null values or not
      return false;
  }
}

bool StatisticsPropagator::HandleJoinAlwaysMatches(
  LogicalJoin& join, std::unique_ptr<LogicalOperator>& node_ptr) {
  switch (join.join_type) {
    case JoinType::RIGHT_SEMI:
    case JoinType::SEMI: {
      const auto columns = join.GetColumnBindings();
      if (join.join_type == JoinType::RIGHT_SEMI) {
        std::swap(join.children[0], join.children[1]);
      }
      // when the right child has no data, return an empty set
      // cannot just return the left child because if the right child has no
      // cardinality then the whole result should be empty.
      // TODO: write better CE logic for limits so that we can just look at
      //  join.children[1].estimated_cardinality.
      auto limit = std::make_unique<LogicalLimit>(
        BoundLimitNode::ConstantValue(1), BoundLimitNode());
      limit->SetEstimatedCardinality(1);
      limit->AddChild(std::move(join.children[1]));
      auto cross_product = std::make_unique<LogicalCrossProduct>(
        std::move(join.children[0]), std::move(limit));
      cross_product->SetEstimatedCardinality(join.estimated_cardinality);
      node_ptr =
        LogicalFilter::SelectColumns(std::move(cross_product), columns);
      types_resolved = false;
      return true;
    }
    case JoinType::INNER: {
      // inner, replace with cross product
      const auto columns = join.GetColumnBindings();
      auto cross_product = std::make_unique<LogicalCrossProduct>(
        std::move(join.children[0]), std::move(join.children[1]));
      cross_product->SetEstimatedCardinality(join.estimated_cardinality);
      node_ptr =
        LogicalFilter::SelectColumns(std::move(cross_product), columns);
      types_resolved = false;
      return true;
    }
    default:
      // anti joins only produce an empty result when the other side has rows -
      // with no rows to match against, every tuple survives.
      // left/mark/single/outer joins still emit their non-matching rows.
      return false;
  }
}

static bool ReturnsOneSide(JoinType type) {
  switch (type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return true;
    default:
      return false;
  }
}

static bool DropsRowsWithoutMatch(JoinType type, idx_t side) {
  switch (type) {
    case JoinType::INNER:
    case JoinType::SEMI:
    case JoinType::RIGHT_SEMI:
      return true;
    case JoinType::MARK:
    case JoinType::ANTI:
    case JoinType::LEFT:
    case JoinType::SINGLE:
      return side == 1;
    case JoinType::RIGHT_ANTI:
    case JoinType::RIGHT:
      return side == 0;
    default:
      return false;
  }
}

static bool EqualsWithoutNulls(ClientContext& context,
                               const LogicalComparisonJoin& join,
                               const JoinCondition& condition,
                               optional_ptr<const BaseStatistics> stats_left,
                               optional_ptr<const BaseStatistics> stats_right) {
  if (!ReturnsOneSide(join.join_type) || join.looks_up_outer_rows) {
    return false;
  }
  NotNullExpressionAnalyzer analyzer(context);
  if ((stats_left && !stats_left->CanHaveNull()) ||
      analyzer.IsNotNull(*join.children[0], condition.GetLHS())) {
    return true;
  }
  return join.join_type != JoinType::ANTI &&
         ((stats_right && !stats_right->CanHaveNull()) ||
          analyzer.IsNotNull(*join.children[1], condition.GetRHS()));
}

void StatisticsPropagator::PropagateStatistics(
  LogicalComparisonJoin& join, std::unique_ptr<LogicalOperator>& node_ptr) {
  for (idx_t i = 0; i < join.conditions.size(); i++) {
    auto& condition = join.conditions[i];
    if (!condition.IsComparison()) {
      PropagateExpression(condition.JoinExpressionReference());
      switch (ClassifyFilter(condition.GetJoinExpression())) {
        case FilterPropagateResult::FILTER_ALWAYS_FALSE:
        case FilterPropagateResult::FILTER_FALSE_OR_NULL:
          if (HandleJoinNeverMatches(join, node_ptr)) {
            return;
          }
          break;
        default:
          break;
      }
      continue;
    }

    const auto stats_left = PropagateExpression(condition.LeftReference());
    const auto stats_right = PropagateExpression(condition.RightReference());
    const bool is_null_safe = condition.GetComparisonType() ==
                              ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    if (is_null_safe &&
        EqualsWithoutNulls(optimizer.context, join, condition, stats_left.get(),
                           stats_right.get())) {
      condition = JoinCondition(std::move(condition.LeftReference()),
                                std::move(condition.RightReference()),
                                ExpressionType::COMPARE_EQUAL);
    }
    if (stats_left && stats_right) {
      if (ComparisonAcceptsNulls(condition.GetComparisonType()) &&
          stats_left->CanHaveNull() && stats_right->CanHaveNull()) {
        // null values are equal in this join, and both sides can have null
        // values nothing to do here
        continue;
      }
      auto prune_result = PropagateComparison(*stats_left, *stats_right,
                                              condition.GetComparisonType());
      // Add stats to logical_join for perfect hash join
      condition.SetLeftStats(stats_left->ToUnique());
      condition.SetRightStats(stats_right->ToUnique());
      switch (prune_result) {
        case FilterPropagateResult::FILTER_FALSE_OR_NULL:
        case FilterPropagateResult::FILTER_ALWAYS_FALSE:
          // filter is always false or null, none of the join conditions matter
          if (HandleJoinNeverMatches(join, node_ptr)) {
            return;
          }
          break;
        case FilterPropagateResult::FILTER_ALWAYS_TRUE:
          // filter is always true
          // If this is the inequality for an AsOf join,
          // then we must leave it in because it also flags
          // the semantics of restricting to a single match
          // so we can't replace it with an equi-join on the remaining
          // conditions.
          if (join.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
            switch (condition.GetComparisonType()) {
              case ExpressionType::COMPARE_GREATERTHAN:
              case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
              case ExpressionType::COMPARE_LESSTHAN:
              case ExpressionType::COMPARE_LESSTHANOREQUALTO:
                continue;
              default:
                break;
            }
          }
          if (join.conditions.size() > 1) {
            // there are multiple conditions: erase this condition
            join.conditions.erase(join.conditions.begin() + i);
            i--;
            removed_expressions = true;
            continue;
          }
          // this is the only condition and it is always true: all conditions
          // are true
          if (HandleJoinAlwaysMatches(join, node_ptr)) {
            removed_expressions = true;
            return;
          }
          break;
        default:
          break;
      }
    }
    // after we have propagated, we can update the statistics on both sides
    // note that it is fine to do this now, even if the same column is used
    // again later e.g. if we have i=j AND i=k, and the stats for j and k are
    // disjoint, we know there are no results so if we have e.g. i: [0, 100], j:
    // [0, 25], k: [75, 100] we can set i: [0, 25] after the first comparison,
    // and statically determine that the second comparison is false

    // note that we can't update statistics the same for all join types: mark,
    // single, left and anti joins keep rows of one side that match nothing, so
    // only the side that is searched for matches is reduced to the range of the
    // other one
    auto comparison = condition.GetComparisonType();
    if (comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM && stats_left &&
        stats_right) {
      comparison = ExpressionType::COMPARE_EQUAL;
    }
    if (ComparisonAcceptsNulls(comparison)) {
      continue;
    }
    if (!is_null_safe && !join.looks_up_outer_rows &&
        (join.join_type == JoinType::INNER ||
         join.join_type == JoinType::SEMI)) {
      UpdateFilterStatistics(condition.GetLHS(), condition.GetRHS(),
                             comparison);
      auto updated_stats_left = PropagateExpression(condition.LeftReference());
      auto updated_stats_right =
        PropagateExpression(condition.RightReference());

      // Try to push lhs stats down rhs and vice versa
      if (stats_left && stats_right && updated_stats_left &&
          updated_stats_right &&
          condition.GetLHS().GetExpressionType() ==
            ExpressionType::BOUND_COLUMN_REF &&
          condition.GetRHS().GetExpressionType() ==
            ExpressionType::BOUND_COLUMN_REF) {
        CreateFilterFromJoinStats(join.children[0], condition.LeftReference(),
                                  *stats_left, *updated_stats_left, 1);
        CreateFilterFromJoinStats(join.children[1], condition.RightReference(),
                                  *stats_right, *updated_stats_right, 1);

        // Update join_stats when is already part of the join
        condition.SetLeftStats(std::move(updated_stats_left));
        condition.SetRightStats(std::move(updated_stats_right));
      }
      continue;
    }
    if (!stats_left || !stats_right ||
        join.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        (join.join_type == JoinType::MARK &&
         (stats_left->CanHaveNull() || stats_right->CanHaveNull()))) {
      continue;
    }
    const auto matching_left = stats_left->ToUnique();
    const auto matching_right = stats_right->ToUnique();
    UpdateFilterStatistics(*matching_left, *matching_right, comparison);
    if (DropsRowsWithoutMatch(join.join_type, 0)) {
      CreateFilterFromJoinStats(join.children[0], condition.LeftReference(),
                                *stats_left, *matching_left,
                                MAX_KEPT_SHARE_OF_RANGE);
    }
    if (DropsRowsWithoutMatch(join.join_type, 1)) {
      CreateFilterFromJoinStats(
        join.children[1], condition.RightReference(), *stats_right,
        *matching_right,
        join.join_type == JoinType::MARK || join.join_type == JoinType::ANTI
          ? MAX_KEPT_SHARE_OF_SEARCHED_RANGE
          : MAX_KEPT_SHARE_OF_RANGE);
    }
  }
}

void StatisticsPropagator::PropagateStatistics(
  LogicalAnyJoin& join, std::unique_ptr<LogicalOperator>& node_ptr) {
  // propagate the expression into the join condition
  // note that a condition that is TRUE_OR_NULL does not always match: a NULL
  // condition rejects the pair
  PropagateExpression(join.condition);
  switch (ClassifyFilter(*join.condition)) {
    case FilterPropagateResult::FILTER_ALWAYS_TRUE:
      HandleJoinAlwaysMatches(join, node_ptr);
      break;
    case FilterPropagateResult::FILTER_ALWAYS_FALSE:
    case FilterPropagateResult::FILTER_FALSE_OR_NULL:
      HandleJoinNeverMatches(join, node_ptr);
      break;
    default:
      break;
  }
}

void StatisticsPropagator::MultiplyCardinalities(
  std::unique_ptr<NodeStatistics>& stats, NodeStatistics& new_stats) {
  if (!stats->has_estimated_cardinality ||
      !new_stats.has_estimated_cardinality || !stats->has_max_cardinality ||
      !new_stats.has_max_cardinality) {
    stats = nullptr;
    return;
  }
  stats->estimated_cardinality = std::max<idx_t>(
    stats->estimated_cardinality, new_stats.estimated_cardinality);
  auto new_max =
    Hugeint::Multiply(NumericCast<int64_t>(stats->max_cardinality),
                      NumericCast<int64_t>(new_stats.max_cardinality));
  if (new_max < std::numeric_limits<int64_t>::max()) {
    int64_t result;
    if (!Hugeint::TryCast<int64_t>(new_max, result)) {
      throw InternalException("Overflow in cast in statistics propagation");
    }
    D_ASSERT(result >= 0);
    stats->max_cardinality = idx_t(result);
  } else {
    stats = nullptr;
  }
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::JoinCardinalities(
  const JoinType join_type, std::unique_ptr<NodeStatistics> left,
  std::unique_ptr<NodeStatistics> right) {
  switch (join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
    case JoinType::SINGLE:
      return left;
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return right;
    default:
      break;
  }
  if (!left || !right || !left->has_max_cardinality ||
      !right->has_max_cardinality) {
    return nullptr;
  }
  const auto unmatched_rows = left->max_cardinality + right->max_cardinality;
  left->max_cardinality =
    std::max<idx_t>(left->max_cardinality, IsRightOuterJoin(join_type));
  right->max_cardinality =
    std::max<idx_t>(right->max_cardinality, IsLeftOuterJoin(join_type));
  MultiplyCardinalities(left, *right);
  if (left && join_type == JoinType::OUTER) {
    left->max_cardinality = std::max(left->max_cardinality, unmatched_rows);
  }
  return left;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalJoin& join, std::unique_ptr<LogicalOperator>& node_ptr) {
  // first propagate through the children of the join
  D_ASSERT(join.children.size() == 2);
  auto left_stats = PropagateStatistics(join.children[0]);
  auto right_stats = PropagateStatistics(join.children[1]);
  auto result = JoinCardinalities(join.join_type, std::move(left_stats),
                                  std::move(right_stats));

  auto join_type = join.join_type;
  // depending on the join type, we might need to alter the statistics
  // LEFT, FULL, RIGHT OUTER and SINGLE joins can introduce null values
  // this requires us to alter the statistics after this point in the query plan
  bool adds_null_on_left = IsRightOuterJoin(join_type);
  bool adds_null_on_right =
    IsLeftOuterJoin(join_type) || join_type == JoinType::SINGLE;

  std::vector<ColumnBinding> left_bindings, right_bindings;
  if (adds_null_on_left) {
    left_bindings = join.children[0]->GetColumnBindings();
  }
  if (adds_null_on_right) {
    right_bindings = join.children[1]->GetColumnBindings();
  }

  // then propagate into the join conditions
  switch (join.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      PropagateStatistics(downCast<LogicalComparisonJoin>(join), node_ptr);
      break;
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      PropagateStatistics(downCast<LogicalAnyJoin>(join), node_ptr);
      break;
    default:
      break;
  }

  if (adds_null_on_right) {
    // left or full outer join: set IsNull() to true for all rhs statistics
    for (auto& binding : right_bindings) {
      auto stats = statistics_map.find(binding);
      if (stats != statistics_map.end()) {
        stats->second->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
      }
    }
  }
  if (adds_null_on_left) {
    // right or full outer join: set IsNull() to true for all lhs statistics
    for (auto& binding : left_bindings) {
      auto stats = statistics_map.find(binding);
      if (stats != statistics_map.end()) {
        stats->second->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
      }
    }
  }
  return result;
}

static void MaxCardinalities(std::unique_ptr<NodeStatistics>& stats,
                             NodeStatistics& new_stats) {
  if (!stats->has_estimated_cardinality ||
      !new_stats.has_estimated_cardinality || !stats->has_max_cardinality ||
      !new_stats.has_max_cardinality) {
    stats = nullptr;
    return;
  }
  stats->estimated_cardinality = std::max<idx_t>(
    stats->estimated_cardinality, new_stats.estimated_cardinality);
  stats->max_cardinality =
    std::max<idx_t>(stats->max_cardinality, new_stats.max_cardinality);
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalPositionalJoin& join, std::unique_ptr<LogicalOperator>& node_ptr) {
  D_ASSERT(join.type == LogicalOperatorType::LOGICAL_POSITIONAL_JOIN);

  // first propagate through the children of the join
  D_ASSERT(join.children.size() == 2);
  auto result = PropagateStatistics(join.children[0]);
  const auto right_stats = PropagateStatistics(join.children[1]);
  if (result && right_stats) {
    MaxCardinalities(result, *right_stats);
  } else {
    result = nullptr;
  }

  // No conditions.

  // Positional Joins are always FULL OUTER

  // set IsNull() to true for all lhs statistics
  auto left_bindings = join.children[0]->GetColumnBindings();
  for (auto& binding : left_bindings) {
    auto stats = statistics_map.find(binding);
    if (stats != statistics_map.end()) {
      stats->second->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
  }

  // set IsNull() to true for all rhs statistics
  auto right_bindings = join.children[1]->GetColumnBindings();
  for (auto& binding : right_bindings) {
    auto stats = statistics_map.find(binding);
    if (stats != statistics_map.end()) {
      stats->second->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
  }

  return result;
}

static double StoredNumber(const Value& value) {
  switch (value.type().InternalType()) {
    case PhysicalType::INT32:
      return value.GetValueUnsafe<int32_t>();
    case PhysicalType::INT64:
      return static_cast<double>(value.GetValueUnsafe<int64_t>());
    default:
      return value.GetValue<double>();
  }
}

static double CountValues(const BaseStatistics& stats) {
  return StoredNumber(NumericStats::Max(stats)) -
         StoredNumber(NumericStats::Min(stats)) + 1;
}

double StatisticsPropagator::MatchingShareOfRange(
  const BaseStatistics& column, const BaseStatistics& other,
  const ExpressionType comparison) {
  if (column.GetType() != other.GetType() ||
      !TypeIsIntegral(column.GetType().InternalType()) ||
      !NumericStats::HasMinMax(column) || !NumericStats::HasMinMax(other)) {
    return 1;
  }
  const auto matching = column.ToUnique();
  const auto matching_other = other.ToUnique();
  UpdateFilterStatistics(*matching, *matching_other, comparison);
  return std::max(0.0, CountValues(*matching)) / CountValues(column);
}

void StatisticsPropagator::CreateFilterFromJoinStats(
  std::unique_ptr<LogicalOperator>& child, std::unique_ptr<Expression>& expr,
  const BaseStatistics& stats_before, const BaseStatistics& stats_after,
  double max_kept_share) {
  // Only do this for colref's stored as integers that have stats
  if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      !TypeIsIntegral(expr->GetReturnType().InternalType()) ||
      !NumericStats::HasMinMax(stats_before) ||
      !NumericStats::HasMinMax(stats_after)) {
    return;
  }

  // Retrieve min/max
  auto min_before = NumericStats::Min(stats_before);
  auto max_before = NumericStats::Max(stats_before);
  auto min_after = NumericStats::Min(stats_after);
  auto max_after = NumericStats::Max(stats_after);
  if (CountValues(stats_after) > max_kept_share * CountValues(stats_before)) {
    return;
  }

  std::vector<std::unique_ptr<Expression>> filter_exprs;
  if (min_after > min_before) {
    filter_exprs.emplace_back(BoundComparisonExpression::Create(
      ExpressionType::COMPARE_GREATERTHANOREQUALTO, expr->Copy(),
      std::make_unique<BoundConstantExpression>(std::move(min_after))));
  }
  if (max_after < max_before) {
    filter_exprs.emplace_back(BoundComparisonExpression::Create(
      ExpressionType::COMPARE_LESSTHANOREQUALTO, expr->Copy(),
      std::make_unique<BoundConstantExpression>(std::move(max_after))));
  }

  if (filter_exprs.empty()) {
    return;
  }

  auto filter = std::make_unique<LogicalFilter>();
  filter->children.emplace_back(std::move(child));
  child = std::move(filter);

  for (auto& filter_expr : filter_exprs) {
    child->expressions.emplace_back(std::move(filter_expr));
  }

  // not allowed to let filter pushdown change mark joins to semi joins.
  // semi joins are potentially slower AND the conversion can ruin column
  // binding information
  FilterPushdown filter_pushdown(
    optimizer,
    {.convert_mark_joins = false,
     .implied_by_join = true,
     .projection_mode =
       FilterPushdown::ProjectionMode::REWRITE_COMPUTED_EXPRESSIONS});
  child = filter_pushdown.Rewrite(std::move(child));
  types_resolved = false;
  statistics_map[downCast<BoundColumnRefExpression>(*expr).Binding()] =
    stats_after.ToUnique();
  PropagateExpression(expr);
}

}  // namespace duckdb
