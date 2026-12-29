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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iterator>

#include "connector/search_filter_builder.hpp"
#include "iresearch/optimizer/filter_pullup.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void RevertFilterPullup(
  LogicalProjection& proj,
  std::vector<std::unique_ptr<Expression>>& expressions) {
  std::unique_ptr<LogicalFilter> filter = std::make_unique<LogicalFilter>();
  for (idx_t i = 0; i < expressions.size(); ++i) {
    filter->expressions.push_back(std::move(expressions[i]));
  }
  expressions.clear();
  filter->children.push_back(std::move(proj.children[0]));
  proj.children[0] = std::move(filter);
}

static void ReplaceExpressionBinding(
  std::vector<std::unique_ptr<Expression>>& proj_expressions, Expression& expr,
  TableIndex proj_table_idx) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    bool found_proj_col = false;
    BoundColumnRefExpression& colref = downCast<BoundColumnRefExpression>(expr);
    // find the corresponding column index in the projection expressions
    for (idx_t proj_idx = 0; proj_idx < proj_expressions.size(); proj_idx++) {
      auto& proj_expr = *proj_expressions[proj_idx];
      if (proj_expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
        if (colref.Equals(proj_expr)) {
          colref.BindingMutable().table_index = proj_table_idx;
          colref.BindingMutable().column_index = ProjectionIndex(proj_idx);
          found_proj_col = true;
          break;
        }
      }
    }
    if (!found_proj_col) {
      // Project a new column
      auto new_colref = colref.Copy();
      colref.BindingMutable().table_index = proj_table_idx;
      colref.BindingMutable().column_index =
        ColumnBinding::PushExpression(proj_expressions, std::move(new_colref));
    }
  }
  ExpressionIterator::EnumerateChildren(expr, [&](Expression& child) {
    return ReplaceExpressionBinding(proj_expressions, child, proj_table_idx);
  });
}

void FilterPullup::ProjectSetOperation(LogicalProjection& proj) {
  std::vector<std::unique_ptr<Expression>> copy_proj_expressions;
  // copying the project expressions, it's useful whether we should revert the
  // filter pullup
  for (idx_t i = 0; i < proj.expressions.size(); ++i) {
    copy_proj_expressions.push_back(proj.expressions[i]->Copy());
  }

  // Replace filter expression bindings, when need we add new columns into the
  // copied projection expression
  std::vector<std::unique_ptr<Expression>> changed_filter_expressions;
  for (idx_t i = 0; i < filters_expr_pullup.size(); ++i) {
    auto copy_filter_expr = filters_expr_pullup[i]->Copy();
    ReplaceExpressionBinding(copy_proj_expressions,
                             (Expression&)*copy_filter_expr, proj.table_index);
    changed_filter_expressions.push_back(std::move(copy_filter_expr));
  }

  /// Case new columns were added into the projection
  // we must skip filter pullup because adding new columns to these operators
  // will change the result
  if (copy_proj_expressions.size() > proj.expressions.size()) {
    RevertFilterPullup(proj, filters_expr_pullup);
    return;
  }

  // now we must replace the filter bindings
  D_ASSERT(filters_expr_pullup.size() == changed_filter_expressions.size());
  for (idx_t i = 0; i < filters_expr_pullup.size(); ++i) {
    filters_expr_pullup[i] = std::move(changed_filter_expressions[i]);
  }
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupProjection(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_PROJECTION);
  RewriteChild(*op, 0);
  auto& proj = downCast<LogicalProjection>(*op);
  const auto kept = absl::c_stable_partition(
    filters_expr_pullup, [](const std::unique_ptr<Expression>& filter) {
      return !sdb::connector::ContainsIndexOnlyPredicate(*filter);
    });
  if (kept != filters_expr_pullup.end()) {
    std::vector<std::unique_ptr<Expression>> search_filters(
      std::make_move_iterator(kept),
      std::make_move_iterator(filters_expr_pullup.end()));
    filters_expr_pullup.erase(kept, filters_expr_pullup.end());
    RevertFilterPullup(proj, search_filters);
  }
  if (!filters_expr_pullup.empty()) {
    for (auto& expr : filters_expr_pullup) {
      if (expr->CanThrow()) {
        // Keep fallible predicates and their guards below the projection.
        RevertFilterPullup(proj, filters_expr_pullup);
        return op;
      }
    }
    ProjectSetOperation(proj);
  }
  return op;
}

}  // namespace duckdb
