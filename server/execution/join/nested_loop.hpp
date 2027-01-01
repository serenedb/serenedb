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

#pragma once

#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/planner/operator/comparison_join.hpp"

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
