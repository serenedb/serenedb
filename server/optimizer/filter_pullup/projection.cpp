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

#include "server/planner/operator/projection.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <span>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pullup.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

static bool TryRebindFilters(const LogicalProjection& proj,
                             std::span<std::unique_ptr<Expression>> filters) {
  column_binding_map_t<ColumnBinding> projected;
  for (const auto& filter : filters) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *filter, [&](const BoundColumnRefExpression& column) {
        projected.try_emplace(column.Binding());
      });
  }
  auto missing = projected.size();
  for (idx_t i = 0; missing > 0 && i < proj.expressions.size(); ++i) {
    const auto& expression = *proj.expressions[i];
    if (expression.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      continue;
    }
    const auto column =
      projected.find(downCast<BoundColumnRefExpression>(expression).Binding());
    if (column != projected.end() && !column->second.column_index.IsValid()) {
      column->second = {proj.table_index, ProjectionIndex(i)};
      --missing;
    }
  }
  if (missing > 0) {
    return false;
  }
  for (auto& filter : filters) {
    RebindColumns(filter, projected);
  }
  return true;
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
    proj.children[0] =
      GeneratePullupFilter(std::move(proj.children[0]), search_filters);
  }
  // Keep fallible predicates and their guards below the projection.
  const bool can_throw = absl::c_any_of(
    filters_expr_pullup, [](const auto& filter) { return filter->CanThrow(); });
  if (can_throw || !TryRebindFilters(proj, filters_expr_pullup)) {
    proj.children[0] =
      GeneratePullupFilter(std::move(proj.children[0]), filters_expr_pullup);
  }
  return op;
}

}  // namespace duckdb
