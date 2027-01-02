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
#include "iresearch/utils/compiler.hpp"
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

}  // namespace

void VectorOperations::WriteToStorage(const Vector& source, data_ptr_t target) {
  if (source.size() == 0) {
    return;
  }

  irs::ResolveOr<FixedWidthTypes::BoolAsByte>(
    source.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE { CopyToStorageLoop<T>(source, target); },
    [&] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented type for WriteToStorage"));
    });
}

}  // namespace duckdb
