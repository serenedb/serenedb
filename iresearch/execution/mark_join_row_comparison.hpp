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

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"

namespace duckdb {

struct MarkJoinRowComparison {
  static void Compare(const Vector& left, const Vector& right,
                      ExpressionType comparison_type, Vector& result);
  static void CompareEquality(const Vector& left, idx_t left_row,
                              idx_t left_count, const Vector& right,
                              idx_t right_count, bool row_is_false[],
                              bool row_is_unknown[]);
};

}  // namespace duckdb
