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

#include "server/planner/operator/top_n.hpp"

namespace duckdb {

idx_t LogicalTopN::EstimateCardinality(ClientContext& context) {
  auto child_cardinality = LogicalOperator::EstimateCardinality(context);
  if (child_cardinality < limit) {
    return child_cardinality;
  }
  return limit;
}

bool LogicalTopN::KeepsFewRows(ClientContext& context, const idx_t kept,
                               LogicalOperator& input) {
  static constexpr idx_t FEW_ROWS = 5000;
  static constexpr double FEW_OF_ALL = 0.007;
  const auto rows = input.EstimateCardinality(context);
  return kept <= FEW_ROWS ||
         static_cast<double>(kept) <= FEW_OF_ALL * static_cast<double>(rows);
}

}  // namespace duckdb
