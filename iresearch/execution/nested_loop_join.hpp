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

#pragma once

#include <span>

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"

namespace duckdb {

class ColumnDataCollection;

struct NestedLoopJoinInner {
  static idx_t Perform(idx_t& ltuple, idx_t& rtuple, DataChunk& left_conditions,
                       DataChunk& right_conditions, SelectionVector& lvector,
                       SelectionVector& rvector,
                       std::span<const JoinCondition> conditions);
};

struct NestedLoopJoinMark {
  static void Perform(DataChunk& left, ColumnDataCollection& right,
                      bool found_match[],
                      std::span<const JoinCondition> conditions,
                      optional_ptr<bool> found_unknown = nullptr);
};

}  // namespace duckdb
