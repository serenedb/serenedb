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

#include "server/optimizer/filter_pullup.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPullup::PullupBothSide(
  std::unique_ptr<LogicalOperator> op) {
  FilterPullup left_pullup(true);
  FilterPullup right_pullup(true);
  left_pullup.RewriteChild(*op, 0);
  right_pullup.RewriteChild(*op, 1);

  // merging filter expressions
  for (idx_t i = 0; i < right_pullup.filters_expr_pullup.size(); ++i) {
    left_pullup.filters_expr_pullup.push_back(
      std::move(right_pullup.filters_expr_pullup[i]));
  }

  if (!left_pullup.filters_expr_pullup.empty()) {
    return GeneratePullupFilter(std::move(op), left_pullup.filters_expr_pullup);
  }
  return op;
}

}  // namespace duckdb
