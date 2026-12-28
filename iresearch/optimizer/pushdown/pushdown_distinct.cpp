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
    const auto child_type = op->children[0]->type;
    const bool ends_set_operation =
      child_type == LogicalOperatorType::LOGICAL_UNION ||
      child_type == LogicalOperatorType::LOGICAL_INTERSECT;
    auto volatile_filters = ExtractFilters([&](const Filter& f) {
      return !ends_set_operation && f.filter->IsVolatile();
    });
    op->children[0] = Rewrite(std::move(op->children[0]));
    return AddLogicalFilter(std::move(op), std::move(volatile_filters));
  }
  // no pushdown through DISTINCT ON (yet?)
  return FinishPushdown(std::move(op));
}

}  // namespace duckdb
