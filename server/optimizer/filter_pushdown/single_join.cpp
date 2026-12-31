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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/planner/operator/comparison_join.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSingleJoin(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(downCast<LogicalJoin>(*op).join_type == JoinType::SINGLE);
  const JoinTables tables{*op->children[0], *op->children[1]};
  FilterPushdown left_pushdown(optimizer, options);
  FilterPushdown right_pushdown(optimizer, options);
  // now check the set of filters
  std::erase_if(filters, [&](std::unique_ptr<Filter>& filter) {
    if (JoinSide::GetJoinSide(filter->bindings, tables.left, tables.right) !=
        JoinSide::LEFT) {
      return false;
    }
    // bindings match left side: push into left
    left_pushdown.filters.push_back(std::move(filter));
    return true;
  });
  left_pushdown.RewriteChild(*op, 0);
  right_pushdown.RewriteChild(*op, 1);
  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
