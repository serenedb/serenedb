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

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

void VectorOperations::DistinctFrom(const Vector& left, const Vector& right,
                                    Vector& result) {
  D_ASSERT(result.GetType() == LogicalType::BOOLEAN);
  Vector comparator_result(LogicalType::TINYINT);
  VectorOperations::DistinctComparator(left, right, comparator_result);
  const idx_t count = comparator_result.size();
  auto cmp_data = comparator_result.Values<int8_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::Writer<bool>(result, count);
  for (idx_t i = 0; i < count; i++) {
    result_data.WriteValue(cmp_data[i].GetValueUnsafe() != 0);
  }
}

void VectorOperations::NotDistinctFrom(const Vector& left, const Vector& right,
                                       Vector& result) {
  D_ASSERT(result.GetType() == LogicalType::BOOLEAN);
  Vector comparator_result(LogicalType::TINYINT);
  VectorOperations::DistinctComparator(left, right, comparator_result);
  const idx_t count = comparator_result.size();
  auto cmp_data = comparator_result.Values<int8_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::Writer<bool>(result, count);
  for (idx_t i = 0; i < count; i++) {
    result_data.WriteValue(cmp_data[i].GetValueUnsafe() == 0);
  }
}

}  // namespace duckdb
