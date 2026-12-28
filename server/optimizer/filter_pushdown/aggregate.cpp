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

#include "server/planner/expression/aggregate.hpp"

#include <absl/algorithm/container.h>

#include <functional>
#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/join.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

struct AggregateInputs {
  const LogicalAggregate& aggr;

  const Expression& GetExpression(ColumnBinding binding) const {
    auto& expr = aggr.GetExpression(binding);
    return binding.table_index == aggr.aggregate_index
             ? *downCast<BoundAggregateExpression>(expr).GetChildren()[0]
             : expr;
  }
};

static std::unique_ptr<Expression> ReplaceOutputs(
  const AggregateInputs& inputs, std::unique_ptr<Expression> root_expr) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    root_expr,
    [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>& expr) {
      D_ASSERT(colref.Depth() == 0);
      // replace the binding with a copy to the expression at the referenced
      // index
      expr = inputs.GetExpression(colref.Binding()).Copy();
    });
  CMUtils::RemoveCompression(root_expr);
  return root_expr;
}

void FilterPushdown::ExtractFilterBindings(
  const Expression& expr, std::vector<ColumnBinding>& bindings) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      bindings.push_back(colref.Binding());
    });
}

static bool ReadsAggregates(const LogicalAggregate& aggr,
                            const Expression& expr) {
  bool reads_aggregates = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      reads_aggregates = reads_aggregates ||
                         column.Binding().table_index == aggr.aggregate_index;
    });
  return reads_aggregates;
}

static bool IsColumnOrItsCast(const Expression& expr) {
  const auto& value =
    BoundCastExpression::IsCast(expr)
      ? BoundCastExpression::Child(downCast<BoundFunctionExpression>(expr))
      : expr;
  return value.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
}

static bool BoundsInput(const LogicalAggregate& aggr,
                        const Expression& filter) {
  if (!BoundComparisonExpression::IsComparison(filter)) {
    return false;
  }
  auto& comparison = downCast<BoundFunctionExpression>(filter);
  auto type = comparison.GetExpressionType();
  std::reference_wrapper<const Expression> output =
    BoundComparisonExpression::Left(comparison);
  std::reference_wrapper<const Expression> limit =
    BoundComparisonExpression::Right(comparison);
  if (limit.get().GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    std::swap(output, limit);
    type = FlipComparisonExpression(type);
  }
  const auto limit_class = limit.get().GetExpressionClass();
  if (output.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
      (limit_class != ExpressionClass::BOUND_CONSTANT &&
       limit_class != ExpressionClass::BOUND_PARAMETER)) {
    return false;
  }
  const auto input = aggr.BoundedInput(
    downCast<BoundColumnRefExpression>(output.get()).Binding(), type);
  return input && IsColumnOrItsCast(*input) && !input->CanThrow();
}

static std::unique_ptr<Expression> ReplaceFirstValues(
  const LogicalAggregate& aggr, std::unique_ptr<Expression> expr) {
  bool only_first_values = true;
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& column,
              std::unique_ptr<Expression>& column_expr) {
      if (column.Binding().table_index != aggr.aggregate_index) {
        return;
      }
      auto& aggregate = downCast<BoundAggregateExpression>(
        *aggr.expressions[column.Binding().column_index]);
      if (aggregate.Function().GetName() != FirstFun::Name ||
          aggregate.GetFilter() || aggregate.IsDistinct()) {
        only_first_values = false;
        return;
      }
      column_expr = aggregate.GetChildren()[0]->Copy();
    });
  return only_first_values ? std::move(expr) : nullptr;
}

static void ReadGroupsOfFirstValues(const LogicalAggregate& aggr,
                                    std::unique_ptr<Expression>& expr) {
  if (!ReadsAggregates(aggr, *expr)) {
    return;
  }
  if (const auto value = ReplaceFirstValues(aggr, expr->Copy())) {
    for (idx_t group = 0; group < aggr.groups.size(); group++) {
      if (Expression::Equals(*value, *aggr.groups[group])) {
        expr = std::make_unique<BoundColumnRefExpression>(
          expr->GetReturnType(),
          ColumnBinding(aggr.group_index, ProjectionIndex(group)));
        return;
      }
    }
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReadGroupsOfFirstValues(aggr, child);
    });
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownAggregate(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
  auto& aggr = downCast<LogicalAggregate>(*op);

  // pushdown into AGGREGATE and GROUP BY
  // we cannot push expressions that refer to the aggregate
  FilterPushdown child_pushdown(optimizer, options);
  const AggregateInputs inputs{aggr};
  const bool keeps_any_row = aggr.KeepsAnyRow();
  for (idx_t i = 0; i < filters.size(); i++) {
    auto& f = *filters[i];
    if (aggr.grouping_sets.size() <= 1 &&
        f.bindings.contains(aggr.aggregate_index)) {
      ReadGroupsOfFirstValues(aggr, f.filter);
      f.ExtractBindings();
    }
    if (f.bindings.contains(aggr.aggregate_index) &&
        (f.filter->IsVolatile() ||
         !(keeps_any_row || BoundsInput(aggr, *f.filter)))) {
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
    if (bindings.empty() &&
        (f.filter->IsVolatile() || f.filter->CanThrow() ||
         absl::c_any_of(aggr.grouping_sets,
                        [](const auto& set) { return set.empty(); }))) {
      // we can never push down empty grouping sets
      continue;
    }

    bool can_pushdown_filter = true;
    for (auto& grp : aggr.grouping_sets) {
      // check for each of the grouping sets if they contain all groups
      for (auto& binding : bindings) {
        if (binding.table_index == aggr.group_index &&
            grp.find(binding.column_index) == grp.end()) {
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
      inputs, *f.filter,
      [](const Expression& expr) { return expr.CanThrow(); });
    if (ReferencesVolatileExpression(inputs, *f.filter) ||
        (throwing_group && options.projection_mode !=
                             ProjectionMode::REWRITE_COMPUTED_EXPRESSIONS)) {
      // Keep volatile evaluation counts and the rows seen by throwing group
      // expressions unchanged.
      continue;
    }
    // no aggregate! we can push this down
    // rewrite any group bindings within the filter
    bool composes_group =
      options.projection_mode != ProjectionMode::ALLOW_COMPUTED_EXPRESSIONS &&
      ReferencesComputedExpression(inputs, *f.filter);
    auto composed = ReplaceOutputs(
      inputs, throwing_group ? f.filter->Copy() : std::move(f.filter));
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
