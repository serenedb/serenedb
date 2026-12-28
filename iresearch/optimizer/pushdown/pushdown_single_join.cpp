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
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSingleJoin(
  std::unique_ptr<LogicalOperator> op,
  irs::containers::FlatHashSet<TableIndex>& left_bindings,
  irs::containers::FlatHashSet<TableIndex>& right_bindings) {
  D_ASSERT(downCast<LogicalJoin>(*op).join_type == JoinType::SINGLE);
  FilterPushdown left_pushdown(optimizer, convert_mark_joins, projection_mode);
  FilterPushdown right_pushdown(optimizer, convert_mark_joins, projection_mode);
  // now check the set of filters
  for (idx_t i = 0; i < filters.size(); i++) {
    auto side = JoinSide::GetJoinSide(filters[i]->bindings, left_bindings,
                                      right_bindings);
    if (side == JoinSide::LEFT) {
      // bindings match left side: push into left
      left_pushdown.filters.push_back(std::move(filters[i]));
      // erase the filter from the list of filters
      filters.erase(filters.begin() + i);
      i--;
    }
  }
  left_pushdown.RewriteChild(*op, 0);
  right_pushdown.RewriteChild(*op, 1);
  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
