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

#include "iresearch/types/null_value.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {
namespace {

template<typename T>

void CopyToStorageLoop(const Vector& source, data_ptr_t target) {
  for (auto entry : source.Values<T>()) {
    Store<T>(entry.IsValid() ? entry.GetValue() : NullValue<T>(),
             target + entry.GetIndex() * sizeof(T));
  }
}

template<typename T>
void ReadFromStorageLoop(data_ptr_t source, idx_t count, Vector& result) {
  auto result_data = FlatVector::Writer<T>(result, count);
  for (idx_t i = 0; i < count; i++) {
    result_data.WriteValue(Load<T>(source + i * sizeof(T)));
  }
}

}  // namespace

void VectorOperations::WriteToStorage(const Vector& source, data_ptr_t target) {
  if (source.size() == 0) {
    return;
  }

  switch (source.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      CopyToStorageLoop<int8_t>(source, target);
      break;
    case PhysicalType::INT16:
      CopyToStorageLoop<int16_t>(source, target);
      break;
    case PhysicalType::INT32:
      CopyToStorageLoop<int32_t>(source, target);
      break;
    case PhysicalType::INT64:
      CopyToStorageLoop<int64_t>(source, target);
      break;
    case PhysicalType::UINT8:
      CopyToStorageLoop<uint8_t>(source, target);
      break;
    case PhysicalType::UINT16:
      CopyToStorageLoop<uint16_t>(source, target);
      break;
    case PhysicalType::UINT32:
      CopyToStorageLoop<uint32_t>(source, target);
      break;
    case PhysicalType::UINT64:
      CopyToStorageLoop<uint64_t>(source, target);
      break;
    case PhysicalType::INT128:
      CopyToStorageLoop<hugeint_t>(source, target);
      break;
    case PhysicalType::UINT128:
      CopyToStorageLoop<uhugeint_t>(source, target);
      break;
    case PhysicalType::FLOAT:
      CopyToStorageLoop<float>(source, target);
      break;
    case PhysicalType::DOUBLE:
      CopyToStorageLoop<double>(source, target);
      break;
    case PhysicalType::INTERVAL:
      CopyToStorageLoop<interval_t>(source, target);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented type for WriteToStorage"));
  }
}

}  // namespace duckdb
