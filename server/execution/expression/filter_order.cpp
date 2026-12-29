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

#include "server/execution/expression/filter_order.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

FilterOrder OrderOf(const Expression& conjunction, FilterReorder reorder) {
  const auto& children =
    downCast<BoundConjunctionExpression>(conjunction).GetChildren();
  D_ASSERT(children.size() > 1);
  auto order = FilterOrder::AsGiven(children.size());
  order.reorder = reorder;
  order.can_throw.reserve(children.size());
  for (idx_t i = 0; i < children.size(); i++) {
    const auto& child = *children[i];
    order.prices[i] =
      ExpressionHeuristics::Price(ExpressionHeuristics::Cost(child));
    order.can_throw.push_back(child.CanThrow());
    order.fixed |= ExpressionBarrier::Contains(child);
  }
  return order;
}

FilterOrder OrderOf(const TableFilterSet& filters,
                    std::vector<idx_t> positions) {
  FilterOrder order{
    .permutation = ExpressionHeuristics::GetInitialOrder(filters),
    .positions = std::move(positions),
  };
  order.prices.reserve(order.permutation.size());
  for (const auto& entry : filters) {
    order.prices.push_back(
      ExpressionHeuristics::Price(ExpressionHeuristics::Cost(entry.Filter())));
    const auto& filter =
      *ExpressionFilter::GetExpressionFilter(entry.Filter(), "AdaptiveFilter")
         .expr;
    // a filter that can throw must keep the order the optimizer put it in
    order.fixed |= filter.CanThrow() || ExpressionBarrier::Contains(filter);
  }
  return order;
}

}  // namespace duckdb
