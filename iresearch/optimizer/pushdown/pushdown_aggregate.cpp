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
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

static std::unique_ptr<Expression> ReplaceGroupBindings(
  LogicalAggregate& aggr, std::unique_ptr<Expression> root_expr) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    root_expr,
    [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>& expr) {
      D_ASSERT(colref.Depth() == 0);
      // replace the binding with a copy to the expression at the referenced
      // index
      expr = aggr.GetExpression(colref.Binding()).Copy();
    });
  return root_expr;
}

void FilterPushdown::ExtractFilterBindings(
  const Expression& expr, std::vector<ColumnBinding>& bindings) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      bindings.push_back(colref.Binding());
    });
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownAggregate(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
  auto& aggr = downCast<LogicalAggregate>(*op);

  // pushdown into AGGREGATE and GROUP BY
  // we cannot push expressions that refer to the aggregate
  FilterPushdown child_pushdown(optimizer, convert_mark_joins, projection_mode);
  for (idx_t i = 0; i < filters.size(); i++) {
    auto& f = *filters[i];
    if (f.bindings.find(aggr.aggregate_index) != f.bindings.end()) {
      // filter on aggregate: cannot pushdown
      continue;
    }
    if (f.bindings.find(aggr.groupings_index) != f.bindings.end()) {
      // filter on GROUPINGS function: cannot pushdown
      continue;
    }
    // no aggregate! we are filtering on a group
    // we can only push this down if the filter is in all grouping sets
    if (aggr.groups.empty()) {
      // empty group - we cannot pushdown the filter
      continue;
    }

    std::vector<ColumnBinding> bindings;
    ExtractFilterBindings(*f.filter, bindings);
    if (bindings.empty()) {
      // we can never push down empty grouping sets
      continue;
    }

    bool can_pushdown_filter = true;
    for (auto& grp : aggr.grouping_sets) {
      // check for each of the grouping sets if they contain all groups
      for (auto& binding : bindings) {
        if (grp.find(binding.column_index) == grp.end()) {
          can_pushdown_filter = false;
          break;
        }
      }
      if (!can_pushdown_filter) {
        break;
      }
    }
    if (!can_pushdown_filter) {
      continue;
    }
    const bool throwing_group = ReferencesExpression(
      aggr, *f.filter,
      [](const Expression& group_expr) { return group_expr.CanThrow(); });
    if (f.filter->IsVolatile() ||
        ReferencesVolatileExpression(aggr, *f.filter) ||
        (throwing_group &&
         projection_mode != ProjectionMode::REWRITE_COMPUTED_EXPRESSIONS)) {
      // Keep volatile evaluation counts and the rows seen by throwing group
      // expressions unchanged.
      continue;
    }
    // no aggregate! we can push this down
    // rewrite any group bindings within the filter
    bool composes_group =
      projection_mode != ProjectionMode::ALLOW_COMPUTED_EXPRESSIONS &&
      ReferencesComputedExpression(aggr, *f.filter);
    auto composed = ReplaceGroupBindings(
      aggr, throwing_group ? f.filter->Copy() : std::move(f.filter));
    // add the filter to the child node
    auto result = composes_group
                    ? child_pushdown.RewriteAndAddFilter(std::move(composed),
                                                         throwing_group)
                    : child_pushdown.AddFilter(std::move(composed));
    if (result == FilterResult::UNSUPPORTED) {
      continue;
    }
    if (result == FilterResult::UNSATISFIABLE) {
      // filter statically evaluates to false, strip tree
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
    // erase the filter from here
    filters.erase(filters.begin() + i);
    i--;
  }
  child_pushdown.GenerateFilters();

  op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
