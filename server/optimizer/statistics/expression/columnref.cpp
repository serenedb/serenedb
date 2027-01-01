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

#include "server/planner/expression/columnref.hpp"

#include "server/optimizer/statistics_propagator.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  BoundColumnRefExpression& colref, std::unique_ptr<Expression>& expr_ptr) {
  auto stats = statistics_map.find(colref.Binding());
  if (stats == statistics_map.end()) {
    return nullptr;
  }
  return stats->second->ToUnique();
}

}  // namespace duckdb
