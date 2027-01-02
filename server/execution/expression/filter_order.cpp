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
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

double WithoutColumns(const Expression& condition, idx_t cost) {
  idx_t columns = 0;
  ExpressionIterator::VisitExpression<BoundReferenceExpression>(
    condition, [&](const BoundReferenceExpression& column) {
      columns += ExpressionHeuristics::Cost(column);
    });
  return static_cast<double>(cost - std::min(cost, columns));
}

}  // namespace

double PriceOf(const Expression& condition) {
  return WithoutColumns(condition, ExpressionHeuristics::Cost(condition));
}

double PriceOf(const TableFilter& filter) {
  return WithoutColumns(
    *ExpressionFilter::GetExpressionFilter(filter, "PriceOf").expr,
    ExpressionHeuristics::Cost(filter));
}

FilterOrder OrderOf(const Expression& conjunction, FilterReorder reorder) {
  const auto& children =
    downCast<BoundConjunctionExpression>(conjunction).GetChildren();
  D_ASSERT(children.size() > 1);
  std::vector<double> prices;
  prices.reserve(children.size());
  for (const auto& child : children) {
    prices.push_back(PriceOf(*child));
  }
  auto order = FilterOrder::AsGiven(std::move(prices));
  order.reorder = reorder;
  order.can_throw.reserve(children.size());
  for (const auto& child : children) {
    order.can_throw.push_back(child->CanThrow());
    order.fixed |= ExpressionBarrier::Contains(*child);
  }
  return order;
}

FilterOrder OrderOf(const TableFilterSet& filters,
                    std::vector<idx_t> positions) {
  std::vector<double> prices;
  for (const auto& entry : filters) {
    prices.push_back(PriceOf(entry.Filter()));
  }
  auto order = FilterOrder::ByPrice(std::move(prices));
  order.positions = std::move(positions);
  for (const auto& entry : filters) {
    const auto& filter =
      *ExpressionFilter::GetExpressionFilter(entry.Filter(), "AdaptiveFilter")
         .expr;
    // a filter that can throw must keep the order the optimizer put it in
    order.fixed |= filter.CanThrow() || ExpressionBarrier::Contains(filter);
  }
  return order;
}

}  // namespace duckdb
