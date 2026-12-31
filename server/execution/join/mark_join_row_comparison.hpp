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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

struct MarkJoinRowComparison {
  static bool CanBeUnknown(const LogicalType& type) {
    return type.id() == LogicalTypeId::TUPLE ||
           type.id() == LogicalTypeId::UNION;
  }
  static void Compare(const Vector& left, const Vector& right,
                      ExpressionType comparison_type, Vector& result);
  //! `inside_row`: the vectors are one column of the rows, not whole rows
  static void CompareEquality(const Vector& left, idx_t left_row,
                              idx_t left_count, const Vector& right,
                              idx_t right_count, bool inside_row,
                              bool row_is_false[], bool row_is_unknown[]);
};

}  // namespace duckdb
