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

#include <type_traits>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {

template<typename T>
IRS_FORCE_INLINE T KeepIn(Vector& result, const T& value) {
  if constexpr (std::is_same_v<T, string_t>) {
    return StringVector::CopyBlob(result, value);
  } else {
    return value;
  }
}

template<typename T>
struct PlainValue {
  using TYPE = T;
  using EXTRA_STATE = bool;

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return UnifiedVectorFormat::GetData<T>(format)[idx];
  }

  static void Assign(Vector& vector, const idx_t idx, const TYPE& value,
                     const bool nulls_last = true) {
    FlatVector::GetDataMutable<T>(vector)[idx] = KeepIn(vector, value);
  }

  // Nothing to do here
  static EXTRA_STATE CreateExtraState() { return false; }

  static void PrepareData(const Vector& input, EXTRA_STATE&,
                          UnifiedVectorFormat& format,
                          const bool nulls_last = true) {
    input.ToUnifiedFormat(format);
  }
};

// Use sort key to serialize/deserialize values
struct SortKeyValue {
  using TYPE = string_t;
  using EXTRA_STATE = Vector;

  static OrderModifiers Modifiers(const bool nulls_last) {
    return OrderModifiers(
      OrderType::ASCENDING,
      nulls_last ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST);
  }

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return UnifiedVectorFormat::GetData<string_t>(format)[idx];
  }

  static void Assign(Vector& vector, const idx_t idx, const TYPE& value,
                     const bool nulls_last = true) {
    CreateSortKeyHelpers::DecodeSortKey(value, vector, idx,
                                        Modifiers(nulls_last));
  }

  static EXTRA_STATE CreateExtraState() { return Vector(LogicalTypeId::BLOB); }

  static void PrepareData(const Vector& input, EXTRA_STATE& extra_state,
                          UnifiedVectorFormat& format,
                          const bool nulls_last = true) {
    extra_state.Reserve(input.size());
    CreateSortKeyHelpers::CreateExactSortKey(
      input, input.size(), Modifiers(nulls_last), extra_state);
    CreateSortKeyHelpers::CopyValidity(input, input.size(), extra_state);
    extra_state.ToUnifiedFormat(format);
  }
};

}  // namespace duckdb
