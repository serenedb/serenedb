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

#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownInnerJoin(
  std::unique_ptr<LogicalOperator> op,
  irs::containers::FlatHashSet<TableIndex>& left_bindings,
  irs::containers::FlatHashSet<TableIndex>& right_bindings) {
  auto& join = downCast<LogicalJoin>(*op);
  D_ASSERT(join.join_type == JoinType::INNER);
  // inner join: gather all the conditions of the inner join and add to the
  // filter list
  if (op->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
    auto& any_join = downCast<LogicalAnyJoin>(join);
    // any join: only one filter to add
    if (AddFilter(std::move(any_join.condition)) ==
        FilterResult::UNSATISFIABLE) {
      // filter statically evaluates to false, strip tree
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  } else {
    // comparison join
    D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
    auto& comp_join = downCast<LogicalComparisonJoin>(join);
    // turn the conditions into filters
    for (auto& i : comp_join.conditions) {
      auto condition = JoinCondition::CreateExpression(std::move(i));
      if (AddFilter(std::move(condition)) == FilterResult::UNSATISFIABLE) {
        // filter statically evaluates to false, strip tree
        return std::make_unique<LogicalEmptyResult>(std::move(op));
      }
    }
  }
  GenerateFilters();

  const bool computes_value_above =
    op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
    downCast<LogicalComparisonJoin>(join).computes_value_above;
  const auto has_projection_map = join.HasProjectionMap();
  std::vector<ColumnBinding> left_before;
  std::vector<ColumnBinding> right_before;
  if (has_projection_map) {
    left_before = op->children[0]->GetColumnBindings();
    right_before = op->children[1]->GetColumnBindings();
  }

  // turn the inner join into a cross product
  auto cross_product = std::make_unique<LogicalCrossProduct>(
    std::move(op->children[0]), std::move(op->children[1]));

  // preserve the estimated cardinality of the operator
  if (op->has_estimated_cardinality) {
    cross_product->SetEstimatedCardinality(op->estimated_cardinality);
  }

  // then push down cross product
  auto result = PushdownCrossProduct(std::move(cross_product));
  auto& joined = result->type == LogicalOperatorType::LOGICAL_FILTER
                   ? *result->children[0]
                   : *result;
  if (joined.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    downCast<LogicalComparisonJoin>(joined).computes_value_above =
      computes_value_above;
  }
  if (has_projection_map &&
      (result->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
       result->type == LogicalOperatorType::LOGICAL_ANY_JOIN)) {
    auto& result_join = downCast<LogicalJoin>(*result);
    result_join.left_projection_map = std::move(join.left_projection_map);
    result_join.right_projection_map = std::move(join.right_projection_map);
    LogicalOperatorVisitor::RemapProjectionMap(
      result_join.left_projection_map, left_before,
      result_join.children[0]->GetColumnBindings());
    LogicalOperatorVisitor::RemapProjectionMap(
      result_join.right_projection_map, right_before,
      result_join.children[1]->GetColumnBindings());
  }
  return result;
}

}  // namespace duckdb
