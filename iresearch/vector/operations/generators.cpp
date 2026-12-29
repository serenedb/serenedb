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

// This file contains the implementation of different generators

#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

template<typename T>
static void TemplatedGenerateSequence(Vector& result, idx_t count,
                                      const SelectionVector& sel, int64_t start,
                                      int64_t increment) {
  D_ASSERT(result.GetType().IsNumeric());
  if (std::cmp_greater(start, NumericLimits<T>::Maximum()) ||
      std::cmp_greater(increment, NumericLimits<T>::Maximum())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Sequence start or increment out of type range"));
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::Writer<T>(result, count);
  auto value = static_cast<uint64_t>(start);
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    result_data.WriteValue(
      static_cast<T>(value + static_cast<uint64_t>(increment) * idx));
  }
}

void VectorOperations::GenerateSequence(Vector& result, idx_t count,
                                        const SelectionVector& sel,
                                        int64_t start, int64_t increment) {
  if (!result.GetType().IsNumeric()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATA_EXCEPTION),
      ERR_MSG("Invalid Type [", result.GetType().ToString(),
              "]: Can only generate sequences for numeric values!"));
  }
  switch (result.GetType().InternalType()) {
    case PhysicalType::INT8:
      TemplatedGenerateSequence<int8_t>(result, count, sel, start, increment);
      break;
    case PhysicalType::INT16:
      TemplatedGenerateSequence<int16_t>(result, count, sel, start, increment);
      break;
    case PhysicalType::INT32:
      TemplatedGenerateSequence<int32_t>(result, count, sel, start, increment);
      break;
    case PhysicalType::UINT32:
      TemplatedGenerateSequence<uint32_t>(result, count, sel, start, increment);
      break;
    case PhysicalType::INT64:
      TemplatedGenerateSequence<int64_t>(result, count, sel, start, increment);
      break;
    case PhysicalType::UINT64:
      TemplatedGenerateSequence<uint64_t>(result, count, sel, start, increment);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented type for generate sequence"));
  }
}

}  // namespace duckdb
