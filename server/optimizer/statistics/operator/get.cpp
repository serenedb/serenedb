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

#include "server/planner/operator/get.hpp"

#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/compile_zonemap.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

static void GetColumnIndex(const std::unique_ptr<Expression>& expr,
                           idx_t& index, Identifier& alias) {
  if (expr->GetExpressionType() == ExpressionType::BOUND_REF) {
    auto& bound_ref = downCast<BoundReferenceExpression>(*expr);
    index = bound_ref.Index();
    alias = bound_ref.GetAlias();
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      GetColumnIndex(child, index, alias);
    });
}

FilterPropagateResult StatisticsPropagator::PropagateTableFilter(
  ColumnBinding stats_binding, BaseStatistics& stats, TableFilter& filter) {
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    filter, "StatisticsPropagator::PropagateTableFilter");

  // get physical storage index of the filter
  // since it is a table filter, every storage index is the same
  idx_t physical_index = DConstants::INVALID_INDEX;
  Identifier column_alias;
  GetColumnIndex(expr_filter.expr, physical_index, column_alias);
  D_ASSERT(physical_index != DConstants::INVALID_INDEX);

  // Check statistics BEFORE HandleFilter (the check needs pre-update stats)
  const auto check_result =
    CompileZonemapChecker(*expr_filter.expr)->Check(stats, nullptr);
  const auto initial_stats = stats.Copy();

  // Save original expression for stats update (HandleFilter may modify
  // filter_expr)
  auto original_expr = expr_filter.expr->Copy();

  auto column_ref = std::make_unique<BoundColumnRefExpression>(
    column_alias, stats.GetType(), stats_binding);
  auto filter_expr = expr_filter.ToExpression(*column_ref);
  auto propagate_result = HandleFilter(filter_expr);
  auto colref = std::make_unique<BoundReferenceExpression>(
    column_alias, stats.GetType(), physical_index);

  // replace BoundColumnRefs with BoundRefs
  ExpressionFilter::ReplaceExpressionRecursive(
    filter_expr, *colref, ExpressionType::BOUND_COLUMN_REF);
  expr_filter.expr = std::move(filter_expr);

  if (propagate_result != FilterPropagateResult::NO_PRUNING_POSSIBLE) {
    // Update stats here because the caller won't call UpdateFilterStatistics
    // for non-default cases
    UpdateExpressionFilterStatistics(stats, *original_expr);
  } else {
    // For NO_PRUNING_POSSIBLE, the caller calls UpdateFilterStatistics which
    // handles stats update
    propagate_result = check_result;
  }
  if (propagate_result != FilterPropagateResult::FILTER_TRUE_OR_NULL) {
    return propagate_result;
  }
  const ExpressionFilter original(std::move(original_expr));
  auto state = ExpressionFilterState::Initialize(context, original);
  return original.HoldsForAllButNull(initial_stats, *state)
           ? propagate_result
           : FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

void StatisticsPropagator::UpdateFilterStatistics(BaseStatistics& input,
                                                  const TableFilter& filter) {
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    filter, "StatisticsPropagator::UpdateFilterStatistics");
  UpdateExpressionFilterStatistics(input, *expr_filter.expr);
}

void StatisticsPropagator::UpdateExpressionFilterStatistics(
  BaseStatistics& input, const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION: {
      if (!BoundComparisonExpression::IsComparison(expr)) {
        break;
      }
      ExpressionType compare_type;
      auto constant = ExpressionFilter::TryGetColumnConstantComparison(
        downCast<BoundFunctionExpression>(expr), compare_type);
      if (!constant) {
        break;
      }
      const auto is_compare_distinct = ComparisonAcceptsNulls(compare_type);
      if (constant->GetValue().type().InternalType() ==
          input.GetType().InternalType()) {
        UpdateFilterStatistics(input, compare_type, constant->GetValue());
      } else if (!is_compare_distinct) {
        input.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
      }
      break;
    }
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& conj = downCast<BoundConjunctionExpression>(expr);
      if (conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
        for (auto& child : conj.GetChildren()) {
          UpdateExpressionFilterStatistics(input, *child);
        }
      }
      break;
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& op = downCast<BoundOperatorExpression>(expr);
      if (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL &&
          !op.GetChildren().empty() &&
          ExpressionFilter::IsSimpleFilterColumnRef(*op.GetChildren()[0])) {
        input.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
      }
      break;
    }
    default:
      break;
  }
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalGet& get, std::unique_ptr<LogicalOperator>& node_ptr) {
  whole_columns = get.EmitsRowsAsRead();
  if (get.function.cardinality) {
    node_stats = get.function.cardinality(context, get.bind_data.get());
  }
  if (!get.function.statistics && !get.function.statistics_extended) {
    // no column statistics to get
    return std::move(node_stats);
  }
  auto& column_ids = get.GetColumnIds();
  for (idx_t i = 0; i < column_ids.size(); i++) {
    std::unique_ptr<BaseStatistics> stats;
    if (get.function.statistics_extended) {
      TableFunctionGetStatisticsInput input(get.bind_data.get(), column_ids[i]);
      stats = get.function.statistics_extended(context, input);
    } else {
      stats = get.function.statistics(context, get.bind_data.get(),
                                      column_ids[i].GetPrimaryIndex());
    }

    if (stats) {
      ColumnBinding binding(get.table_index, ProjectionIndex(i));
      statistics_map.emplace(binding, std::move(stats));
    }
  }
  // push table filters into the statistics
  std::vector<ProjectionIndex> filter_columns;
  filter_columns.reserve(get.table_filters.FilterCount());
  for (auto& kv : get.table_filters) {
    filter_columns.push_back(kv.GetIndex());
  }

  for (auto& table_filter_column : filter_columns) {
    // find the stats
    ColumnBinding stats_binding(get.table_index, table_filter_column);
    auto entry = statistics_map.find(stats_binding);
    if (entry == statistics_map.end()) {
      // no stats for this entry
      continue;
    }
    auto& stats = *entry->second;

    // fetch the table filter
    auto& filter =
      get.table_filters.GetFilterByColumnIndexMutable(table_filter_column);
    auto propagate_result = PropagateTableFilter(stats_binding, stats, filter);
    switch (propagate_result) {
      case FilterPropagateResult::FILTER_ALWAYS_TRUE:
        // filter is always true; it is useless to execute it
        // erase this condition
        get.table_filters.RemoveFilterByColumnIndex(table_filter_column);
        removed_expressions = true;
        break;
      case FilterPropagateResult::FILTER_TRUE_OR_NULL: {
        auto not_null = std::make_unique<BoundOperatorExpression>(
          ExpressionType::OPERATOR_IS_NOT_NULL,
          std::make_unique<BoundReferenceExpression>(stats.GetType(), 0ULL));
        get.table_filters.SetFilterByColumnIndex(
          table_filter_column,
          std::make_unique<ExpressionFilter>(std::move(not_null)));
        break;
      }
      case FilterPropagateResult::FILTER_FALSE_OR_NULL:
      case FilterPropagateResult::FILTER_ALWAYS_FALSE:
        // filter is always false; this entire filter should be replaced by an
        // empty result block
        ReplaceWithEmptyResult(node_ptr);
        return std::make_unique<NodeStatistics>(0U, 0U);
      default:
        // general case: filter can be true or false, update this columns'
        // statistics
        UpdateFilterStatistics(stats, filter);
        break;
    }
  }
  return std::move(node_stats);
}

}  // namespace duckdb
