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

#include "server/planner/operator/order.hpp"

#include "server/optimizer/statistics_propagator.hpp"

namespace duckdb {

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalOrder& order, std::unique_ptr<LogicalOperator>& node_ptr) {
  // first propagate to the child
  node_stats = PropagateStatistics(order.children[0]);

  // then propagate to each of the order expressions
  for (auto& bound_order : order.orders) {
    bound_order.stats = PropagateExpression(bound_order.expression);
  }
  return std::move(node_stats);
}

}  // namespace duckdb
