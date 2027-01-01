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

#include <algorithm>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/column/filter/compare_values.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/masks.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"

namespace duckdb {

bool FindComparedEntries(TextLookup& lookup, ExpressionType comparison,
                         const Value& constant, irs::EntryRanges& out);

class ComparisonFilterExecutor final : public FilterExecutor {
 public:
  bool CanCache() const final { return true; }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final {
    return CreateBooleanCache(values, count);
  }
  ComparisonFilterExecutor(ExpressionType comparison_type_p, Value constant_p)
    : comparison_type(comparison_type_p),
      constant(std::move(constant_p)),
      compare_value(
        DispatchComparison(constant.type().InternalType(), comparison_type,
                           []<typename T, typename OP> -> compare_value_t {
                             return CompareValue<T, OP>;
                           })) {}

  bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) final {
    return FindComparedEntries(lookup, comparison_type, constant, out);
  }

  bool FindNeedles(TextNeedles& out) final {
    if (comparison_type != ExpressionType::COMPARE_EQUAL || constant.IsNull() ||
        constant.type().InternalType() != PhysicalType::VARCHAR) {
      return false;
    }
    out = {.texts = {{.text = StringValue::Get(constant)}}, .prefix = true};
    return true;
  }

  bool Compares(ExpressionType& type, const Value*& value) const final {
    type = comparison_type;
    value = &constant;
    return true;
  }

  bool FiltersValues() const final { return true; }

  bool FilterValue(const_data_ptr_t value, bool valid) final {
    return valid && !constant.IsNull() && compare_value(value, constant);
  }

  void SetConstant(Value constant_p) {
    D_ASSERT(constant_p.type() == constant.type());
    constant = std::move(constant_p);
  }

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (approved_tuple_count == 0) {
      return 0;
    }
    PrepareCapacity(approved_tuple_count);
    const auto before_count = approved_tuple_count;
    if (constant.IsNull()) {
      approved_tuple_count = 0;
    } else if (!sel.IsSet() &&
               vector.GetVectorType() == VectorType::FLAT_VECTOR &&
               approved_tuple_count <= STANDARD_VECTOR_SIZE) {
      uint64_t mask[MASK_WORDS];
      std::fill_n(mask, (approved_tuple_count + 63) / 64, ~uint64_t(0));
      DispatchComparison(constant.type().InternalType(), comparison_type,
                         [&]<typename T, typename OP> {
                           MaskFlat<T, OP>(vector, approved_tuple_count, mask);
                         });
      approved_tuple_count =
        MaskToSelection(mask, approved_tuple_count, result_sel);
    } else {
      UnifiedVectorFormat vdata;
      vector.ToUnifiedFormat(vdata);
      auto& current_sel =
        sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
      approved_tuple_count = DispatchComparison(
        constant.type().InternalType(), comparison_type,
        [&]<typename T, typename OP> {
          const auto predicate = constant.GetValueUnsafe<T>();
          if (vdata.validity.CannotHaveNull()) {
            return TemplatedSelect<T, OP, false>(vdata, predicate, current_sel,
                                                 approved_tuple_count);
          }
          return TemplatedSelect<T, OP, true>(vdata, predicate, current_sel,
                                              approved_tuple_count);
        });
    }
    if (approved_tuple_count != before_count) {
      sel.Initialize(result_sel);
    }
    return approved_tuple_count;
  }

  bool FiltersMasks() const final {
    return !constant.IsNull() &&
           TypeIsConstantSize(constant.type().InternalType());
  }

  void FilterMask(Vector& vector, idx_t count, uint64_t* mask) final {
    D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR &&
             FiltersMasks());
    DispatchComparison<false>(
      constant.type().InternalType(), comparison_type,
      [&]<typename T, typename OP> { MaskFlat<T, OP>(vector, count, mask); });
  }

 private:
  template<typename T, typename OP>
  void MaskFlat(const Vector& vector, idx_t count, uint64_t* mask) const {
    using STORED = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
    const auto data = FlatVector::GetData<STORED>(vector);
    const auto validity = FlatVector::Validity(vector).GetData();
    const auto predicate = constant.GetValueUnsafe<T>();
    for (idx_t first = 0; first < count; first += 64) {
      const auto rows = std::min<idx_t>(64, count - first);
      const auto in_rows =
        rows == 64 ? ~uint64_t(0) : (uint64_t(1) << rows) - 1;
      const auto valid = validity ? validity[first / 64] & in_rows : in_rows;
      const auto dense =
        rows == 64 &&
        (InlineComparison::COMPARES_ANY_BITS<T> || valid == in_rows);
      uint64_t bits = 0;
      if (dense) {
        for (idx_t j = 0; j < 64; j++) {
          bits |= uint64_t(InlineComparison::CompareInline<T, OP>(
                    static_cast<T>(data[first + j]), predicate))
                  << j;
        }
        bits &= valid;
      } else {
        for (auto rest = valid; rest != 0; rest &= rest - 1) {
          const auto j = std::countr_zero(rest);
          bits |= uint64_t(InlineComparison::CompareInline<T, OP>(
                    static_cast<T>(data[first + j]), predicate))
                  << j;
        }
      }
      mask[first / 64] &= bits;
    }
  }

  template<typename T, typename OP, bool CAN_HAVE_NULL>
  idx_t TemplatedSelect(const UnifiedVectorFormat& vdata, T predicate,
                        const SelectionVector& sel,
                        idx_t approved_tuple_count) {
    auto data = UnifiedVectorFormat::GetData<T>(vdata);
    auto& mask = vdata.validity;
    idx_t result_count = 0;
    idx_t i = 0;
    // Limit boolean staging to narrow integers; wider inputs can lose to scalar
    // selection.
    if constexpr (std::is_integral_v<T> && sizeof(T) <= sizeof(uint32_t) &&
                  !CAN_HAVE_NULL) {
      if (!sel.IsSet() && !vdata.sel->IsSet()) {
        std::span<sel_t> output(result_sel.data(), result_sel.Capacity());
        for (; i + 64 <= approved_tuple_count; i += 64) {
          bool matches[64];
          for (idx_t j = 0; j < 64; j++) {
            matches[j] = OP::Operation(data[i + j], predicate);
          }
          result_count += SelectionVector::SelectFromBoolean(
            matches, nullptr, 64, output.subspan(result_count, 64), {}, i);
        }
      }
    }
    for (; i < approved_tuple_count; i++) {
      auto idx = sel.get_index(i);
      auto vector_idx = vdata.sel->get_index(idx);
      bool comparison_result =
        (!CAN_HAVE_NULL || mask.RowIsValid(vector_idx)) &&
        OP::Operation(data[vector_idx], predicate);
      result_sel.set_index(result_count, idx);
      result_count += comparison_result;
    }
    return result_count;
  }

  void PrepareCapacity(idx_t count) {
    if (current_capacity >= count) {
      return;
    }
    current_capacity = AlignValue<idx_t, 8>(count);
    result_sel.Initialize(current_capacity);
  }

  using compare_value_t = bool (*)(const_data_ptr_t value,
                                   const Value& constant);

  template<typename T, typename OP>
  static bool CompareValue(const_data_ptr_t value, const Value& constant) {
    return OP::Operation(Load<T>(value), constant.GetValueUnsafe<T>());
  }

  ExpressionType comparison_type;
  Value constant;
  SelectionVector result_sel;
  idx_t current_capacity = 0;
  compare_value_t compare_value;
};

}  // namespace duckdb
