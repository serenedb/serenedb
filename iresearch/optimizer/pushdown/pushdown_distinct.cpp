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

#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownDistinct(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_DISTINCT);
  auto& distinct = downCast<LogicalDistinct>(*op);
  if (!distinct.order_by) {
    // regular DISTINCT - can just push down
    op->children[0] = Rewrite(std::move(op->children[0]));
    return op;
  }
  // no pushdown through DISTINCT ON (yet?)
  return FinishPushdown(std::move(op));
}

}  // namespace duckdb
