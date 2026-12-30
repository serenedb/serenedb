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

#include "server/planner/operator/pivot.hpp"

namespace duckdb {

LogicalPivot::LogicalPivot(TableIndex pivot_idx,
                           std::unique_ptr<LogicalOperator> plan,
                           BoundPivotInfo info_p)
  : LogicalOperator(LogicalOperatorType::LOGICAL_PIVOT),
    pivot_index(pivot_idx),
    bound_pivot(std::move(info_p)) {
  D_ASSERT(plan);
  children.push_back(std::move(plan));
}

std::vector<ColumnBinding> LogicalPivot::GetColumnBindings() {
  std::vector<ColumnBinding> result;
  for (auto pivot_col_idx :
       ProjectionIndex::GetIndexes(bound_pivot.types.size())) {
    result.emplace_back(pivot_index, pivot_col_idx);
  }
  return result;
}

std::vector<TableIndex> LogicalPivot::GetTableIndex() const {
  return std::vector<TableIndex>{pivot_index};
}

}  // namespace duckdb
