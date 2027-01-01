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

#include "server/planner/operator/secure_view.hpp"

#include <absl/algorithm/container.h>

#include <functional>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

static bool RetainSecureViewFilter(std::unique_ptr<Expression>& expression,
                                   const LogicalSecureView& view) {
  if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = downCast<BoundColumnRefExpression>(*expression);
    if (column.Depth() != 0 ||
        view.output_bindings.size() != view.output_expressions.size()) {
      return false;
    }
    for (idx_t i = 0; i < view.output_bindings.size(); i++) {
      if (column.Binding() == view.output_bindings[i]) {
        expression = view.output_expressions[i]->Copy();
        return true;
      }
    }
    return false;
  }
  bool valid = true;
  ExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<Expression>& child) {
      valid = RetainSecureViewFilter(child, view) && valid;
    });
  return valid;
}

static bool AddTableColumns(
  const Expression& expr,
  std::span<const std::reference_wrapper<const LogicalProjection>> projections,
  const LogicalGet& get, column_binding_set_t& seen,
  std::vector<column_t>& columns) {
  return ExpressionIterator::AllExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& ref) {
      if (!seen.insert(ref.Binding()).second) {
        return true;
      }
      const auto& [table_index, column_index] = ref.Binding();
      const auto projection =
        absl::c_find_if(projections, [&](const LogicalProjection& proj) {
          return proj.table_index == table_index;
        });
      if (projection != projections.end()) {
        return AddTableColumns(*projection->get().expressions[column_index],
                               projections, get, seen, columns);
      }
      const bool known = table_index == get.table_index &&
                         get.GetColumnIds()[column_index].HasPrimaryIndex();
      if (known) {
        columns.push_back(get.GetColumnIds()[column_index].GetPrimaryIndex());
      }
      return known;
    });
}

//! The columns of the table that conditions inside the view read. Null unless
//! the view is a plain chain over one table, where all of them are known
static std::optional<std::vector<column_t>> ConditionColumns(
  const LogicalSecureView& view) {
  std::vector<std::reference_wrapper<const LogicalProjection>> projections;
  std::vector<std::reference_wrapper<const Expression>> conditions;
  const LogicalOperator* op = view.children[0].get();
  for (; op->type != LogicalOperatorType::LOGICAL_GET;
       op = op->children[0].get()) {
    if (op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      projections.emplace_back(downCast<LogicalProjection>(*op));
    } else if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
      for (const auto& condition : op->expressions) {
        conditions.emplace_back(*condition);
      }
    } else if (op->type != LogicalOperatorType::LOGICAL_SECURE_VIEW) {
      return std::nullopt;
    }
  }
  const auto& get = downCast<LogicalGet>(*op);
  column_binding_set_t seen;
  std::vector<column_t> columns;
  const bool known =
    get.children.empty() && !get.table_filters.HasFilters() &&
    !get.table_filters.HasMultiColumnFilters() &&
    absl::c_all_of(conditions, [&](const Expression& condition) {
      return !condition.HasSubquery() &&
             AddTableColumns(condition, projections, get, seen, columns);
    });
  return known ? std::optional{std::move(columns)} : std::nullopt;
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSecureView(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_SECURE_VIEW);
  // filters can be pushed into a secure view, but only if evaluating them on
  // rows that the view does not emit cannot be observed from the outside.
  // Expressions that can throw an error or have side effects are wrapped in a
  // barrier: those are never pushed past an operator inside the view that
  // removes rows, and are always evaluated after the filters they end up next
  // to.
  auto& secure_view = downCast<LogicalSecureView>(*op);
  if (!filters.empty() && !secure_view.propagate_statistics &&
      !op->has_estimated_cardinality) {
    op->SetEstimatedCardinality(
      op->children[0]->EstimateCardinality(optimizer.context));
  }
  FilterPushdown child_pushdown(optimizer, options);
  const bool adds_barrier = absl::c_any_of(filters, [](const auto& f) {
    return ExpressionBarrier::Required(*f->filter) &&
           !ExpressionBarrier::IsBarrier(*f->filter);
  });
  const auto condition_columns =
    adds_barrier ? ConditionColumns(secure_view) : std::nullopt;
  for (auto& f : filters) {
    auto expr = std::move(f->filter);
    if (secure_view.has_source) {
      auto source_filter = expr->Copy();
      if (!RetainSecureViewFilter(source_filter, secure_view)) {
        source_filter.reset();
      }
      secure_view.source_filters.push_back(std::move(source_filter));
    }
    // the operators inside the view are never shown - report the filter as part
    // of the boundary node instead
    secure_view.pushed_filters.push_back(expr->ToString());
    if (ExpressionBarrier::Required(*expr)) {
      expr = ExpressionBarrier::Wrap(std::move(expr), condition_columns);
    }
    if (child_pushdown.AddFilter(std::move(expr)) ==
        FilterResult::UNSATISFIABLE) {
      // filter statically evaluates to false, strip tree
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  }
  filters.clear();
  child_pushdown.GenerateFilters();

  // note that the boundary node is always kept in place, even if the child
  // collapses into an empty result - the plan outside the view must not depend
  // on anything the optimizer learns about the contents of the view
  op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
  return op;
}

}  // namespace duckdb
