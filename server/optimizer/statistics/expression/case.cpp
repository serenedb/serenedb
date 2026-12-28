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

#include "server/planner/expression/case.hpp"

#include "server/optimizer/statistics_propagator.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  BoundCaseExpression& bound_case, std::unique_ptr<Expression>& expr_ptr) {
  // propagate in all the children
  auto result_stats = PropagateExpression(bound_case.ElseMutable());
  for (auto& case_check : bound_case.CaseChecksMutable()) {
    PropagateExpression(case_check.when_expr);
    auto then_stats = PropagateExpression(case_check.then_expr);
    if (!then_stats) {
      result_stats.reset();
    } else if (result_stats) {
      result_stats->Merge(*then_stats);
    }
  }
  return result_stats;
}

}  // namespace duckdb
