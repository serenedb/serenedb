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

#include <memory>
#include <ranges>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_nullability.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

static std::unique_ptr<Expression> ReplaceColRefWithNull(
  std::unique_ptr<Expression> root_expr,
  const irs::containers::FlatHashSet<TableIndex>& bindings) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    root_expr, [&](BoundColumnRefExpression& bound_colref,
                   std::unique_ptr<Expression>& expr) {
      if (bindings.contains(bound_colref.Binding().table_index)) {
        // replace it with a constant NULL
        expr = std::make_unique<BoundConstantExpression>(
          Value(expr->GetReturnType()));
      }
    });
  return root_expr;
}

bool FilterRemovesNull(
  Optimizer& optimizer, const Expression& expr,
  const irs::containers::FlatHashSet<TableIndex>& bindings) {
  const auto is_null = [&](const Expression& child) {
    return ExpressionBecomesNull(
      child, [&](const BoundColumnRefExpression& column) {
        return column.Depth() == 0 &&
               bindings.contains(column.Binding().table_index);
      });
  };
  if (ConditionIsNotTrue(expr, is_null, is_null)) {
    return true;
  }
  auto filter = std::make_unique<LogicalFilter>();
  filter->expressions.push_back(ReplaceColRefWithNull(expr.Copy(), bindings));
  optimizer.rewriter.VisitOperator(*filter);

  // check if all expressions are foldable
  for (const auto& expression : filter->expressions) {
    if (!expression->IsFoldable()) {
      return false;
    }
    // we flattened the result into a scalar, check if it is FALSE or NULL
    Value val;
    if (!ExpressionExecutor::TryEvaluateFoldable(optimizer.context, *expression,
                                                 val)) {
      return false;
    }
    val = val.DefaultCastAs(LogicalType::BOOLEAN);
    if (val.IsNull() || !BooleanValue::Get(val)) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownLeftJoin(
  std::unique_ptr<LogicalOperator> op) {
  auto& join = downCast<LogicalJoin>(*op);
  const JoinTables tables{*op->children[0], *op->children[1]};
  FilterPushdown left_pushdown(optimizer, options);
  FilterPushdown right_pushdown(optimizer, options);
  // for a comparison join we create a FilterCombiner that checks if we can push
  // conditions on LHS join conditions into the RHS of the join
  FilterCombiner filter_combiner(optimizer);
  const auto isComparison =
    (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
     op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN);
  if (isComparison) {
    // add all comparison conditions
    auto& comparison_join = downCast<LogicalComparisonJoin>(*op);
    for (auto& cond : comparison_join.conditions) {
      if (cond.IsComparison()) {
        filter_combiner.AddFilter(BoundComparisonExpression::Create(
          cond.GetComparisonType(), cond.GetLHS().Copy(),
          cond.GetRHS().Copy()));
      } else {
        filter_combiner.AddFilter(cond.GetJoinExpression().Copy());
      }
    }
  }
  // now check the set of filters
  std::vector<std::unique_ptr<Filter>> remaining_filters;
  for (idx_t i = 0; i < filters.size(); i++) {
    auto side =
      JoinSide::GetJoinSide(filters[i]->bindings, tables.left, tables.right);
    if (side == JoinSide::LEFT) {
      // bindings match left side
      // we can push the filter into the left side
      if (isComparison) {
        // we MIGHT be able to push it down the RHS as well, but only if it is a
        // comparison that matches the join predicates we use the FilterCombiner
        // to figure this out add the expression to the FilterCombiner
        filter_combiner.AddFilter(filters[i]->filter->Copy());
      }
      left_pushdown.filters.push_back(std::move(filters[i]));
      // erase the filter from the list of filters
      filters.erase(filters.begin() + i);
      i--;
    } else if (op->type != LogicalOperatorType::LOGICAL_ASOF_JOIN) {
      // bindings match right side or both sides: we cannot directly push it
      // into the right however, if the filter removes rows with null values
      // from the RHS we can turn the left outer join in an inner join, and then
      // push down as we would push down an inner join Edit: This is only
      // possible if the bindings match BOTH sides, so the filter can be pushed
      // down to both children. If the filter can only be applied to the right
      // side, and the filter filters all tuples, then the inner join cannot be
      // converted.
      if (FilterRemovesNull(optimizer, *filters[i]->filter, tables.right)) {
        // the filter removes NULL values, turn it into an inner join
        join.join_type = JoinType::INNER;
        // now we can do more pushdown
        // move all filters we added to the left_pushdown back into the filter
        // list
        filters.append_range(std::views::as_rvalue(left_pushdown.filters));
        filters.append_range(std::views::as_rvalue(remaining_filters));
        // now push down the inner join
        return PushdownInnerJoin(std::move(op));
      }
      // we should keep the filters which do not remove NULL values
      remaining_filters.push_back(std::move(filters[i]));
      filters.erase(filters.begin() + i);
      i--;
    }
  }
  // finally we check the FilterCombiner to see if there are any predicates we
  // can push into the RHS we only added (1) predicates that have JoinSide::BOTH
  // from the conditions, and (2) predicates that have JoinSide::LEFT from the
  // filters we check now if this combination generated any new filters that are
  // only on JoinSide::RIGHT this happens if, e.g. a join condition is (i=a) and
  // there is a filter (i=500), we can then push the filter (a=500) into the RHS
  filter_combiner.GenerateFilters([&](std::unique_ptr<Expression> filter) {
    if (JoinSide::GetJoinSide(*filter, tables.left, tables.right) ==
        JoinSide::RIGHT) {
      right_pushdown.AddFilter(std::move(filter));
    }
  });
  right_pushdown.GenerateFilters();
  left_pushdown.RewriteChild(*op, 0);

  bool has_unsatisfiable_condition = false;

  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& comparison_join = downCast<LogicalComparisonJoin>(join);
    for (auto& cond : comparison_join.conditions) {
      if (!cond.IsComparison()) {
        if (AddFilter(cond.GetJoinExpression().Copy()) ==
            FilterResult::UNSATISFIABLE) {
          has_unsatisfiable_condition = true;
          break;
        }
      }
    }
  } else if (op->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
    auto& any_join = downCast<LogicalAnyJoin>(join);
    if (AddFilter(any_join.condition->Copy()) == FilterResult::UNSATISFIABLE) {
      has_unsatisfiable_condition = true;
    }
  }

  if (has_unsatisfiable_condition && join.join_type == JoinType::LEFT) {
    // Keep the join so its NULL-extended rows retain the original column
    // bindings.
    auto& right = op->children[1];
    if (right->type != LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
      right = std::make_unique<LogicalEmptyResult>(std::move(right));
    }
  } else {
    right_pushdown.RewriteChild(*op, 1);
  }

  filters.append_range(std::views::as_rvalue(remaining_filters));

  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
