//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/nested_loop_join.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"

namespace duckdb {
class ColumnDataCollection;

struct NestedLoopJoinInner {
	static idx_t Perform(idx_t &ltuple, idx_t &rtuple, DataChunk &left_conditions, DataChunk &right_conditions,
	                     SelectionVector &lvector, SelectionVector &rvector, const std::vector<JoinCondition> &conditions);
};

struct NestedLoopJoinMark {
	static void Perform(DataChunk &left, ColumnDataCollection &right, bool found_match[],
	                    const std::vector<JoinCondition> &conditions, optional_ptr<bool> found_unknown = nullptr);
};

} // namespace duckdb
