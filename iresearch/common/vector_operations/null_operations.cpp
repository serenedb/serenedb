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

// This file contains the implementation of the
// IS NULL/NOT IS NULL operators

#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

template<bool INVERSE>
static void IsNullLoop(const Vector& input, Vector& result) {
  D_ASSERT(result.GetType() == LogicalType::BOOLEAN);

  const bool is_constant = input.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (is_constant || !input.Validity().CanHaveNull()) {
    const bool is_null = is_constant && ConstantVector::IsNull(input);
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    ConstantVector::GetData<bool>(result)[0] = is_null != INVERSE;
    return;
  }
  const auto valid = RowMask::OfValid(input, input.size());
  VectorOperations::SetBooleans(result, INVERSE ? valid : ~valid);
}

void VectorOperations::IsNotNull(const Vector& input, Vector& result) {
  IsNullLoop<true>(input, result);
}

void VectorOperations::IsNull(const Vector& input, Vector& result) {
  IsNullLoop<false>(input, result);
}

bool VectorOperations::HasNotNull(const Vector& input) {
  auto count = input.size();
  if (count == 0) {
    return false;
  }
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return !ConstantVector::IsNull(input);
  } else {
    auto entries = input.Validity();
    if (!entries.CanHaveNull()) {
      return true;
    }
    for (idx_t i = 0; i < count; i++) {
      if (entries.IsValid(i)) {
        return true;
      }
    }
    return false;
  }
}

bool VectorOperations::HasNull(const Vector& input) {
  return CountNotNull(input) != input.size();
}

idx_t VectorOperations::CountNotNull(const Vector& input) {
  if (input.GetVectorType() == VectorType::FLAT_VECTOR) {
    return FlatVector::Validity(input).CountValid(input.size());
  }
  return RowMask::OfValid(input, input.size()).Count();
}

}  // namespace duckdb
