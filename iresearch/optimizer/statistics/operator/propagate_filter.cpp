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

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_between_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool IsCompareDistinct(ExpressionType type) {
  return type == ExpressionType::COMPARE_DISTINCT_FROM ||
         type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
}

bool StatisticsPropagator::ExpressionIsConstant(Expression& expr,
                                                const Value& val) {
  Value expr_value;
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    expr_value = downCast<BoundConstantExpression>(expr).GetValue();
  } else if (expr.IsFoldable()) {
    if (!ExpressionExecutor::TryEvaluateFoldable(context, expr, expr_value)) {
      return false;
    }
  } else {
    return false;
  }
  D_ASSERT(expr_value.type() == val.type());
  return Value::NotDistinctFrom(expr_value, val);
}

bool StatisticsPropagator::ExpressionIsConstantOrNull(Expression& expr,
                                                      const Value& val) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& bound_function = downCast<BoundFunctionExpression>(expr);
  return ConstantOrNull::IsConstantOrNull(bound_function, val);
}

void StatisticsPropagator::SetStatisticsNotNull(ColumnBinding binding) {
  auto entry = statistics_map.find(binding);
  if (entry == statistics_map.end()) {
    return;
  }
  entry->second->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
}

void StatisticsPropagator::UpdateFilterStatistics(
  BaseStatistics& stats, ExpressionType comparison_type,
  const Value& constant) {
  // regular comparisons removes all null values
  if (!IsCompareDistinct(comparison_type)) {
    stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
  }
  if (!stats.GetType().IsNumeric()) {
    // don't handle non-numeric columns here (yet)
    return;
  }
  if (!NumericStats::HasMinMax(stats)) {
    // no stats available: skip this
    return;
  }
  switch (comparison_type) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      // X < constant OR X <= constant
      // max becomes the constant
      NumericStats::SetMax(stats, constant);
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      // X > constant OR X >= constant
      // min becomes the constant
      NumericStats::SetMin(stats, constant);
      break;
    case ExpressionType::COMPARE_EQUAL:
      // X = constant
      // both min and max become the constant
      NumericStats::SetMin(stats, constant);
      NumericStats::SetMax(stats, constant);
      break;
    default:
      break;
  }
}

void StatisticsPropagator::UpdateFilterStatistics(
  BaseStatistics& lstats, BaseStatistics& rstats,
  ExpressionType comparison_type) {
  // regular comparisons removes all null values
  if (!IsCompareDistinct(comparison_type)) {
    lstats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
    rstats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
  }
  D_ASSERT(lstats.GetType() == rstats.GetType());
  if (!lstats.GetType().IsNumeric()) {
    // don't handle non-numeric columns here (yet)
    return;
  }
  if (!NumericStats::HasMinMax(lstats) || !NumericStats::HasMinMax(rstats)) {
    // no stats available: skip this
    return;
  }
  switch (comparison_type) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      // LEFT < RIGHT OR LEFT <= RIGHT
      // we know that every value of left is smaller (or equal to) every value
      // in right i.e. if we have left = [-50, 250] and right = [-100, 100]

      // we know that left.max is AT MOST equal to right.max
      // because any value in left that is BIGGER than right.max will not pass
      // the filter
      NumericStats::ClampMax(lstats, rstats);

      // we also know that right.min is AT MOST equal to left.min
      // because any value in right that is SMALLER than left.min will not pass
      // the filter
      NumericStats::ClampMin(rstats, lstats);
      // so in our example, the bounds get updated as follows:
      // left: [-50, 100], right: [-50, 100]
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      // LEFT > RIGHT OR LEFT >= RIGHT
      // we know that every value of left is bigger (or equal to) every value in
      // right this is essentially the inverse of the less than (or equal to)
      // scenario
      NumericStats::ClampMax(rstats, lstats);
      NumericStats::ClampMin(lstats, rstats);
      break;
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      // LEFT = RIGHT
      // only the tightest bounds pass
      // so if we have e.g. left = [-50, 250] and right = [-100, 100]
      // the tighest bounds are [-50, 100]
      // select the highest min
      NumericStats::ClampMin(rstats, lstats);
      NumericStats::ClampMin(lstats, rstats);
      // select the lowest max
      NumericStats::ClampMax(rstats, lstats);
      NumericStats::ClampMax(lstats, rstats);
      break;
    default:
      break;
  }
}

void StatisticsPropagator::UpdateFilterStatistics(
  const Expression& left, const Expression& right,
  ExpressionType comparison_type) {
  // first check if either side is a bound column ref
  // any column ref involved in a comparison will not be null after the
  // comparison
  bool compare_distinct = IsCompareDistinct(comparison_type);
  if (!compare_distinct &&
      left.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    SetStatisticsNotNull((downCast<BoundColumnRefExpression>(left)).Binding());
  }
  if (!compare_distinct &&
      right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    SetStatisticsNotNull((downCast<BoundColumnRefExpression>(right)).Binding());
  }
  // check if this is a comparison between a constant and a column ref
  optional_ptr<const BoundConstantExpression> constant;
  optional_ptr<const BoundColumnRefExpression> columnref;
  if (left.GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
      right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    constant = &downCast<BoundConstantExpression>(left);
    columnref = &downCast<BoundColumnRefExpression>(right);
    comparison_type = FlipComparisonExpression(comparison_type);
  } else if (left.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
             right.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
    columnref = &downCast<BoundColumnRefExpression>(left);
    constant = &downCast<BoundConstantExpression>(right);
  } else if (left.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
             right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    // comparison between two column refs
    auto& left_column_ref = downCast<BoundColumnRefExpression>(left);
    auto& right_column_ref = downCast<BoundColumnRefExpression>(right);
    auto lentry = statistics_map.find(left_column_ref.Binding());
    auto rentry = statistics_map.find(right_column_ref.Binding());
    if (lentry == statistics_map.end() || rentry == statistics_map.end()) {
      return;
    }
    UpdateFilterStatistics(*lentry->second, *rentry->second, comparison_type);
  } else {
    // unsupported filter
    return;
  }
  if (constant && columnref) {
    // comparison between columnref
    auto entry = statistics_map.find(columnref->Binding());
    if (entry == statistics_map.end()) {
      return;
    }
    UpdateFilterStatistics(*entry->second, comparison_type,
                           constant->GetValue());
  }
}

void StatisticsPropagator::UpdateFilterStatistics(const Expression& condition) {
  // in filters, we check for constant comparisons with bound columns
  // if we find a comparison in the form of e.g. "i=3", we can update our
  // statistics for that column
  if (condition.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    auto& between = downCast<BoundFunctionExpression>(condition);
    auto& input = BoundBetweenExpression::Input(between);
    auto& lower_bound = BoundBetweenExpression::LowerBound(between);
    auto& upper_bound = BoundBetweenExpression::UpperBound(between);
    auto lower_comparison =
      BoundBetweenExpression::LowerComparisonType(between);
    auto upper_comparison =
      BoundBetweenExpression::UpperComparisonType(between);
    UpdateFilterStatistics(input, lower_bound, lower_comparison);
    UpdateFilterStatistics(input, upper_bound, upper_comparison);
  }
  if (BoundComparisonExpression::IsComparison(condition)) {
    auto& comparison = downCast<BoundFunctionExpression>(condition);
    auto& left = BoundComparisonExpression::Left(comparison);
    auto& right = BoundComparisonExpression::Right(comparison);
    UpdateFilterStatistics(left, right, comparison.GetExpressionType());
  }
}

FilterPropagateResult StatisticsPropagator::ClassifyFilter(
  Expression& condition) {
  if (ExpressionIsConstant(condition, Value::BOOLEAN(true))) {
    return FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }

  if (ExpressionIsConstantOrNull(condition, Value::BOOLEAN(true))) {
    return FilterPropagateResult::FILTER_TRUE_OR_NULL;
  }

  if (ExpressionIsConstant(condition, Value::BOOLEAN(false))) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  } else if (ExpressionIsConstantOrNull(condition, Value::BOOLEAN(false))) {
    return FilterPropagateResult::FILTER_FALSE_OR_NULL;
  }

  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

static irs::containers::NodeHashSet<TableIndex> GetFilterBindings(
  const Expression& condition) {
  irs::containers::NodeHashSet<TableIndex> bindings;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    condition, [&](const BoundColumnRefExpression& column_ref) {
      if (column_ref.Depth() == 0) {
        bindings.insert(column_ref.Binding().table_index);
      }
    });
  return bindings;
}

bool StatisticsPropagator::SimplifyFilter(
  std::unique_ptr<Expression>& condition) {
  if (condition->GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
    return false;
  }
  auto& conjunction = downCast<BoundConjunctionExpression>(*condition);
  auto& children = conjunction.GetChildrenMutable();
  const auto is_and =
    conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
  bool changed = false;

  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    auto& child = children[child_idx];
    changed |= SimplifyFilter(child);

    const auto is_true = ExpressionIsConstant(*child, Value::BOOLEAN(true));
    const auto is_false = ExpressionIsConstant(*child, Value::BOOLEAN(false));
    const auto is_false_or_null =
      ExpressionIsConstantOrNull(*child, Value::BOOLEAN(false));
    if ((is_and && (is_false || is_false_or_null)) || (!is_and && is_true)) {
      condition =
        std::make_unique<BoundConstantExpression>(Value::BOOLEAN(!is_and));
      return true;
    }
    if ((is_and && is_true) || (!is_and && (is_false || is_false_or_null))) {
      children.erase(children.begin() + child_idx);
      child_idx--;
      changed = true;
    }
  }
  if (children.empty()) {
    condition =
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(is_and));
    return true;
  }
  if (children.size() == 1) {
    condition = std::move(children[0]);
    return true;
  }
  return changed;
}

FilterPropagateResult StatisticsPropagator::PropagateCondition(
  std::unique_ptr<Expression>& condition) {
  irs::containers::NodeHashSet<TableIndex> original_bindings;
  if (mode == StatisticsPropagationMode::FILTER_SIMPLIFICATION) {
    original_bindings = GetFilterBindings(*condition);
  }
  PropagateExpression(condition);
  if (mode == StatisticsPropagationMode::FILTER_SIMPLIFICATION) {
    SimplifyFilter(condition);
    filter_bindings_changed |=
      original_bindings != GetFilterBindings(*condition);
  }
  return ClassifyFilter(*condition);
}

FilterPropagateResult StatisticsPropagator::HandleFilter(
  std::unique_ptr<Expression>& condition) {
  auto prune_result = PropagateCondition(condition);
  if (prune_result == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
    // cannot prune this filter: propagate statistics from the filter
    UpdateFilterStatistics(*condition);
  }
  return prune_result;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalFilter& filter, std::unique_ptr<LogicalOperator>& node_ptr) {
  // first propagate to the child
  node_stats = PropagateStatistics(filter.children[0]);
  if (filter.children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
    ReplaceWithEmptyResult(node_ptr);
    return std::make_unique<NodeStatistics>(0U, 0U);
  }

  const bool runs_in_any_order =
    Settings::Get<FilterReorderSetting>(context) == FilterReorder::ALWAYS;
  // then propagate to each of the expressions
  for (idx_t i = 0; i < filter.expressions.size(); i++) {
    auto& condition = filter.expressions[i];
    auto prune_result = runs_in_any_order ? PropagateCondition(condition)
                                          : HandleFilter(condition);
    if (prune_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      // filter is always true; it is useless to execute it
      // erase this condition
      filter.expressions.erase(filter.expressions.begin() + i);
      removed_expressions = true;
      i--;
      if (filter.expressions.empty()) {
        // if there is a projection map, we should keep the filter
        // the physical planner will eventually skip the filter, but will keep
        // the correct columns.
        if (filter.projection_map.empty()) {
          node_ptr = std::move(filter.children[0]);
        }
        return std::move(node_stats);
      }
    } else if ((prune_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
                prune_result == FilterPropagateResult::FILTER_FALSE_OR_NULL) &&
               !condition->IsVolatile() &&
               !filter.children[0]->HasVolatileExpressions()) {
      // filter is always false or null; this entire filter should be replaced
      // by an empty result block
      ReplaceWithEmptyResult(node_ptr);
      return std::make_unique<NodeStatistics>(0U, 0U);
    }
  }
  if (runs_in_any_order) {
    for (auto& condition : filter.expressions) {
      UpdateFilterStatistics(*condition);
    }
  }
  // the max cardinality of a filter is the cardinality of the input (i.e. no
  // tuples get filtered)
  return std::move(node_stats);
}

}  // namespace duckdb
