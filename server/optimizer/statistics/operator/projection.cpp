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

#include "server/optimizer/statistics_propagator.hpp"

namespace duckdb {

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalProjection& proj, std::unique_ptr<LogicalOperator>& node_ptr) {
  // first propagate to the child
  node_stats = PropagateStatistics(proj.children[0]);
  if (proj.children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
    ReplaceWithEmptyResult(node_ptr);
    return std::move(node_stats);
  }
  // then propagate to each of the expressions
  for (idx_t i = 0; i < proj.expressions.size(); i++) {
    auto stats = PropagateExpression(proj.expressions[i]);
    if (stats) {
      ColumnBinding binding(proj.table_index, ProjectionIndex(i));
      statistics_map.insert(std::make_pair(binding, std::move(stats)));
    }
  }
  return std::move(node_stats);
}

}  // namespace duckdb
