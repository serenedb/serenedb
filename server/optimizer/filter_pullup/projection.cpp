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
#include <absl/container/inlined_vector.h>

#include <iterator>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pullup.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {
namespace {

bool TryRebindFilters(const LogicalProjection& proj,
                      std::span<std::unique_ptr<Expression>> filters) {
  struct Replacement {
    ColumnBinding* binding;
    idx_t first;
    ProjectionIndex projected;
  };
  expression_map_t<idx_t> missing;
  missing.reserve(filters.size());
  absl::InlinedVector<Replacement, 8> replacements;
  replacements.reserve(filters.size());
  for (auto& filter : filters) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      filter,
      [&](BoundColumnRefExpression& column, std::unique_ptr<Expression>&) {
        const auto it = missing.try_emplace(column, replacements.size()).first;
        replacements.emplace_back(&column.BindingMutable(), it->second);
      });
  }
  for (auto index : ProjectionIndex::GetIndexes(proj.expressions.size())) {
    if (missing.empty()) {
      break;
    }
    const auto& expr = *proj.expressions[index];
    if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      continue;
    }
    if (const auto it = missing.find(expr); it != missing.end()) {
      replacements[it->second].projected = index;
      missing.erase(it);
    }
  }
  if (!missing.empty()) {
    return false;
  }
  for (const auto& replacement : replacements) {
    *replacement.binding = {proj.table_index,
                            replacements[replacement.first].projected};
  }
  return true;
}

}  // namespace

std::unique_ptr<LogicalOperator> FilterPullup::PullupProjection(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_PROJECTION);
  RewriteChild(*op, 0);
  if (filters_expr_pullup.empty()) {
    return op;
  }
  auto& proj = downCast<LogicalProjection>(*op);
  const auto kept = absl::c_stable_partition(
    filters_expr_pullup, [](const std::unique_ptr<Expression>& filter) {
      return !sdb::connector::ContainsIndexOnlyPredicate(*filter);
    });
  const bool all_index_only = kept == filters_expr_pullup.begin();
  if (!all_index_only && kept != filters_expr_pullup.end()) {
    const auto split = std::make_move_iterator(kept);
    std::vector<std::unique_ptr<Expression>> search_filters(
      split, std::make_move_iterator(filters_expr_pullup.end()));
    filters_expr_pullup = std::vector<std::unique_ptr<Expression>>(
      std::make_move_iterator(filters_expr_pullup.begin()), split);
    proj.children[0] =
      GeneratePullupFilter(std::move(proj.children[0]), search_filters);
  }
  if (all_index_only ||
      absl::c_any_of(filters_expr_pullup,
                     [](const auto& expr) { return expr->CanThrow(); }) ||
      !TryRebindFilters(proj, filters_expr_pullup)) {
    proj.children[0] =
      GeneratePullupFilter(std::move(proj.children[0]), filters_expr_pullup);
  }
  return op;
}

}  // namespace duckdb
