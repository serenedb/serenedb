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

#include "server/execution/join/mark_join_row_comparison.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

//! A row inside of a row is one value
static void CompareRowEqualityInternal(const Vector& left, idx_t left_row,
                                       idx_t left_count, const Vector& right,
                                       idx_t right_count, const bool active[],
                                       bool inside_row, bool row_is_false[],
                                       bool row_is_unknown[]) {
  if (inside_row || left.GetType().id() != LogicalTypeId::TUPLE) {
    Vector left_reference(left.GetType(), 1);
    ConstantVector::Reference(left_reference, count_t(right_count), left,
                              left_row, left_count);
    Vector comparison(LogicalType::BOOLEAN, right_count);
    VectorOperations::Equals(left_reference, right, comparison);

    UnifiedVectorFormat comparison_format;
    comparison.ToUnifiedFormat(comparison_format);
    auto comparison_data = comparison_format.GetData<bool>();
    for (idx_t right_row = 0; right_row < right_count; right_row++) {
      if (!active[right_row] || row_is_false[right_row]) {
        continue;
      }
      auto comparison_idx = comparison_format.sel->get_index(right_row);
      if (!comparison_format.validity.RowIsValid(comparison_idx)) {
        row_is_unknown[right_row] = true;
      } else if (!comparison_data[comparison_idx]) {
        row_is_false[right_row] = true;
        row_is_unknown[right_row] = false;
      }
    }
    return;
  }

  D_ASSERT(right.GetType().id() == LogicalTypeId::TUPLE);
  UnifiedVectorFormat left_format;
  UnifiedVectorFormat right_format;
  left.ToUnifiedFormat(left_format);
  right.ToUnifiedFormat(right_format);
  auto left_idx = left_format.sel->get_index(left_row);

  bool child_active[STANDARD_VECTOR_SIZE] = {false};
  for (idx_t right_row = 0; right_row < right_count; right_row++) {
    if (!active[right_row] || row_is_false[right_row]) {
      continue;
    }
    auto right_idx = right_format.sel->get_index(right_row);
    if (!left_format.validity.RowIsValid(left_idx) ||
        !right_format.validity.RowIsValid(right_idx)) {
      row_is_unknown[right_row] = true;
    } else {
      child_active[right_row] = true;
    }
  }

  auto& left_children = StructVector::GetEntries(left);
  auto& right_children = StructVector::GetEntries(right);
  D_ASSERT(left_children.size() == right_children.size());
  for (idx_t child_idx = 0; child_idx < left_children.size(); child_idx++) {
    CompareRowEqualityInternal(
      left_children[child_idx], left_row, left_count, right_children[child_idx],
      right_count, child_active, true, row_is_false, row_is_unknown);
  }
}

void MarkJoinRowComparison::CompareEquality(const Vector& left, idx_t left_row,
                                            idx_t left_count,
                                            const Vector& right,
                                            idx_t right_count, bool inside_row,
                                            bool row_is_false[],
                                            bool row_is_unknown[]) {
  D_ASSERT(left.GetType() == right.GetType());
  D_ASSERT(right_count <= STANDARD_VECTOR_SIZE);
  bool active[STANDARD_VECTOR_SIZE];
  for (idx_t right_row = 0; right_row < right_count; right_row++) {
    active[right_row] = !row_is_false[right_row];
  }
  CompareRowEqualityInternal(left, left_row, left_count, right, right_count,
                             active, inside_row, row_is_false, row_is_unknown);
  for (idx_t right_row = 0; right_row < right_count; right_row++) {
    D_ASSERT(!row_is_false[right_row] || !row_is_unknown[right_row]);
  }
}

void MarkJoinRowComparison::Compare(const Vector& left, const Vector& right,
                                    ExpressionType comparison_type,
                                    Vector& result) {
  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::ValidityMutable(result).Reset(right.size());
  switch (comparison_type) {
    case ExpressionType::COMPARE_EQUAL:
      return VectorOperations::Equals(left, right, result);
    case ExpressionType::COMPARE_NOTEQUAL:
      return VectorOperations::NotEquals(left, right, result);
    case ExpressionType::COMPARE_LESSTHAN:
      return VectorOperations::LessThan(left, right, result);
    case ExpressionType::COMPARE_GREATERTHAN:
      return VectorOperations::GreaterThan(left, right, result);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return VectorOperations::LessThanEquals(left, right, result);
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return VectorOperations::GreaterThanEquals(left, right, result);
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return VectorOperations::DistinctFrom(left, right, result);
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return VectorOperations::NotDistinctFrom(left, right, result);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported comparison type for MARK join"));
  }
}

}  // namespace duckdb
