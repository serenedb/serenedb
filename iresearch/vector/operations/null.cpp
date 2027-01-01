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

// This file contains the implementation of the
// IS NULL/NOT IS NULL operators

#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {
namespace {

template<bool INVERSE>
void IsNullLoop(const Vector& input, Vector& result) {
  D_ASSERT(result.GetType() == LogicalType::BOOLEAN);

  auto count = input.size();
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    auto result_data = ConstantVector::GetData<bool>(result);
    *result_data =
      INVERSE ? !ConstantVector::IsNull(input) : ConstantVector::IsNull(input);
    return;
  }
  const auto entries = input.Validity();
  if (!entries.CanHaveNull()) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    *ConstantVector::GetData<bool>(result) = INVERSE;
  } else {
    result.SetVectorType(VectorType::FLAT_VECTOR);
    auto result_data = FlatVector::Writer<bool>(result, count);
    for (idx_t i = 0; i < count; i++) {
      result_data.WriteValue(INVERSE ? entries.IsValid(i)
                                     : !entries.IsValid(i));
    }
  }
}

template<bool VALID>
bool HasAny(const Vector& input) {
  const auto count = input.size();
  if (count == 0) {
    return false;
  }
  switch (input.GetVectorType()) {
    case VectorType::FLAT_VECTOR: {
      const auto& validity = FlatVector::Validity(input);
      return VALID ? !validity.CheckAllInvalid(count)
                   : !validity.CheckAllValid(count);
    }
    case VectorType::CONSTANT_VECTOR:
      return ConstantVector::IsNull(input) != VALID;
    default: {
      const auto entries = input.Validity();
      if (entries.CannotHaveNull()) {
        return VALID;
      }
      for (idx_t i = 0; i < count; i++) {
        if (entries.IsValid(i) == VALID) {
          return true;
        }
      }
      return false;
    }
  }
}

}  // namespace

void VectorOperations::IsNotNull(const Vector& input, Vector& result) {
  IsNullLoop<true>(input, result);
}

void VectorOperations::IsNull(const Vector& input, Vector& result) {
  IsNullLoop<false>(input, result);
}

bool VectorOperations::HasNotNull(const Vector& input) {
  return HasAny<true>(input);
}

bool VectorOperations::HasNull(const Vector& input) {
  return HasAny<false>(input);
}

idx_t VectorOperations::CountNotNull(const Vector& input) {
  auto count = input.size();

  switch (input.GetVectorType()) {
    case VectorType::FLAT_VECTOR:
      return FlatVector::Validity(input).CountValid(count);
    case VectorType::CONSTANT_VECTOR:
      if (!ConstantVector::IsNull(input)) {
        return count;
      }
      return 0;
    default: {
      auto validity = input.Validity();
      if (validity.CannotHaveNull()) {
        return count;
      }
      idx_t valid = 0;
      for (idx_t i = 0; i < count; ++i) {
        if (validity.IsValid(i)) {
          valid++;
        }
      }
      return valid;
    }
  }
}

}  // namespace duckdb
