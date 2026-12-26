////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/operator/logical_top_n.hpp"

namespace duckdb {

LogicalTopN::LogicalTopN(std::vector<BoundOrderByNode> orders, idx_t limit,
                         idx_t offset)
  : LogicalOperator(LogicalOperatorType::LOGICAL_TOP_N),
    orders(std::move(orders)),
    limit(limit),
    offset(offset) {}

LogicalTopN::~LogicalTopN() = default;

idx_t LogicalTopN::EstimateCardinality(ClientContext& context) {
  auto child_cardinality = LogicalOperator::EstimateCardinality(context);
  if (child_cardinality < limit) {
    return child_cardinality;
  }
  return limit;
}

}  // namespace duckdb
