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

// This file contains the implementation of numeric inplace ops
// += *= /= -= %=

#include <algorithm>

#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// In-Place Addition
//===--------------------------------------------------------------------===//

void VectorOperations::AddInPlace(Vector& input, int64_t right) {
  D_ASSERT(input.GetType().id() == LogicalTypeId::POINTER);
  if (right == 0) {
    return;
  }
  const idx_t count = input.size();
  switch (input.GetVectorType()) {
    case VectorType::CONSTANT_VECTOR: {
      D_ASSERT(!ConstantVector::IsNull(input));
      auto data = ConstantVector::GetData<uintptr_t>(input);
      *data += UnsafeNumericCast<uintptr_t>(right);
      break;
    }
    default: {
      D_ASSERT(input.GetVectorType() == VectorType::FLAT_VECTOR);
      auto data = FlatVector::GetDataMutable<uintptr_t>(input);
      for (idx_t i = 0; i < count; i++) {
        data[i] = UnsafeNumericCast<uintptr_t>(
          UnsafeNumericCast<int64_t>(data[i]) + right);
      }
      break;
    }
  }
}

}  // namespace duckdb
