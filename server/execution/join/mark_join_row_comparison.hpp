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

#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

//! What the compared vectors are of the rows
enum class RowPart : uint8_t {
  Whole,
  //! A NULL makes the comparison unknown
  Column,
  //! Of a row that is a column: one value with its other fields, so a NULL
  //! equals a NULL
  Field,
};

struct MarkJoinRowComparison {
  static bool CanBeUnknown(const LogicalType& type) {
    return type.id() == LogicalTypeId::TUPLE ||
           type.id() == LogicalTypeId::UNION;
  }
  static void CompareEquality(RowPart part, const Vector& left, idx_t left_row,
                              idx_t left_count, const Vector& right,
                              idx_t right_count, bool row_is_false[],
                              bool row_is_unknown[]);
};

}  // namespace duckdb
