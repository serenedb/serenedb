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

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/function/create_sort_key.hpp"

namespace duckdb {

struct HistogramFunctor {
  template<typename T>
  static void HistogramFinalize(T value, Vector& result, idx_t offset) {
    FlatVector::GetDataMutable<T>(result)[offset] = value;
  }

  static bool CreateExtraState() { return false; }

  static void PrepareData(const Vector& input, bool&,
                          UnifiedVectorFormat& result) {
    input.ToUnifiedFormat(result);
  }

  template<typename T>
  static T ExtractValue(UnifiedVectorFormat& bin_data, idx_t offset,
                        AggregateInputData&) {
    return UnifiedVectorFormat::GetData<T>(
      bin_data)[bin_data.sel->get_index(offset)];
  }
};

struct HistogramStringFunctorBase {
  template<typename T>
  static T ExtractValue(UnifiedVectorFormat& bin_data, idx_t offset,
                        AggregateInputData& aggr_input) {
    const auto& value = UnifiedVectorFormat::GetData<T>(
      bin_data)[bin_data.sel->get_index(offset)];
    return aggr_input.allocator.CopyString(value);
  }
};

struct HistogramStringFunctor : HistogramStringFunctorBase {
  template<typename T>
  static void HistogramFinalize(T value, Vector& result, idx_t offset) {
    FlatVector::GetDataMutable<string_t>(result)[offset] =
      StringVector::CopyBlob(result, value);
  }

  static bool CreateExtraState() { return false; }

  static void PrepareData(const Vector& input, bool&,
                          UnifiedVectorFormat& result) {
    input.ToUnifiedFormat(result);
  }
};

struct HistogramGenericFunctor : HistogramStringFunctorBase {
  template<typename T>
  static void HistogramFinalize(T value, Vector& result, idx_t offset) {
    CreateSortKeyHelpers::DecodeSortKey(
      value, result, offset,
      OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
  }

  static Vector CreateExtraState() { return Vector(LogicalType::BLOB); }

  static void PrepareData(const Vector& input, Vector& extra_state,
                          UnifiedVectorFormat& result) {
    OrderModifiers modifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);
    extra_state.Reserve(input.size());
    CreateSortKeyHelpers::CreateSortKey(input, modifiers, extra_state);
    input.Flatten();
    extra_state.Flatten();
    FlatVector::ValidityMutable(extra_state)
      .Initialize(FlatVector::Validity(input));
    extra_state.ToUnifiedFormat(result);
  }
};

}  // namespace duckdb
