//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/mark_join_row_comparison.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"

namespace duckdb {

struct MarkJoinRowComparison {
	static void Compare(const Vector &left, const Vector &right, ExpressionType comparison_type, Vector &result);
	static void CompareEquality(const Vector &left, idx_t left_row, idx_t left_count, const Vector &right,
	                            idx_t right_count, bool row_is_false[], bool row_is_unknown[]);
};

} // namespace duckdb
