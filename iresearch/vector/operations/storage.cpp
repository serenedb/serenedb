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
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/exception.hpp"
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

  irs::ResolveOr<FixedWidthTypes::BoolAsByte>(
    source.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE { CopyToStorageLoop<T>(source, target); },
    [&] {
      throw NotImplementedException("Unimplemented type for WriteToStorage");
    });
}

}  // namespace duckdb
