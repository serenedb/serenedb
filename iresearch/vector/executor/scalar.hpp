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

#include <array>
#include <bit>
#include <functional>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/row_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

//! Internal execution engine shared by the named scalar executor facades.
struct ScalarExecutor {
  using VectorRef = std::reference_wrapper<const Vector>;

  static constexpr idx_t BATCH_SIZE = 256;

 private:
  template<uint64_t MASKS>
  static consteval auto MaskKeys() {
    std::array<uint64_t, std::popcount(MASKS)> keys;
    for (uint64_t i = 0, mask = 0; i < keys.size(); mask++) {
      if ((MASKS >> mask & 1) != 0) {
        keys[i++] = mask;
      }
    }
    return keys;
  }

  template<uint64_t MASKS>
  using MaskAxis = irs::ArrayAxis<MaskKeys<MASKS>()>;

  template<idx_t N>
  static constexpr uint64_t FLAT_MASKS =
    (uint64_t(1) << ((uint64_t(1) << N) - 1)) - 1;

  struct InputProfile {
    uint64_t constant_mask = 0;
    bool all_constant = true;
    bool all_flat_or_constant = true;
    bool any_constant_null = false;
  };

  template<size_t N, size_t... Is>
  static inline InputProfile GetInputProfile(
    const std::array<VectorRef, N>& inputs, std::index_sequence<Is...>) {
    InputProfile result;
    auto classify = [&](auto input_index) {
      constexpr idx_t INPUT_INDEX = decltype(input_index)::value;
      auto vector_type = inputs[INPUT_INDEX].get().GetVectorType();
      if (vector_type == VectorType::CONSTANT_VECTOR) {
        if constexpr (INPUT_INDEX < 64) {
          result.constant_mask |= uint64_t(1) << INPUT_INDEX;
        }
        result.any_constant_null |=
          ConstantVector::IsNull(inputs[INPUT_INDEX].get());
      } else {
        result.all_constant = false;
        result.all_flat_or_constant &= vector_type == VectorType::FLAT_VECTOR;
      }
    };
    (classify(std::integral_constant<idx_t, Is>{}), ...);
    return result;
  }

  template<idx_t INPUT_INDEX, uint64_t CONSTANT_MASK>
  static inline idx_t InputIndex(idx_t row) {
    if constexpr (CONSTANT_MASK & (uint64_t(1) << INPUT_INDEX)) {
      return 0;
    } else {
      return row;
    }
  }

  template<bool ADDS_NULLS, bool PRESERVE_RESULT_VALIDITY,
           uint64_t CONSTANT_MASK, size_t N, size_t... Is>
  static inline ValidityMask& PrepareFlatResultValidity(
    const std::array<VectorRef, N>& inputs, Vector& result, idx_t count,
    std::index_sequence<Is...>) {
    auto& result_validity = FlatVector::ValidityMutable(result);
    bool initialized = false;
    auto combine = [&](auto input_index) {
      constexpr idx_t INPUT_INDEX = decltype(input_index)::value;
      if constexpr (!(CONSTANT_MASK & (uint64_t(1) << INPUT_INDEX))) {
        auto& input_validity = FlatVector::Validity(inputs[INPUT_INDEX].get());
        if (input_validity.CanHaveNull()) {
          if (!initialized) {
            if constexpr (ADDS_NULLS) {
              result_validity.Copy(input_validity, count);
            } else {
              result_validity.Initialize(input_validity);
            }
            initialized = true;
          } else {
            result_validity.Combine(input_validity, count);
          }
        }
      }
    };
    (combine(std::integral_constant<idx_t, Is>{}), ...);
    if (!initialized) {
      if constexpr (PRESERVE_RESULT_VALIDITY) {
        if constexpr (ADDS_NULLS) {
          ValidityMask preserved(result_validity, count);
          result_validity.Initialize(preserved);
        }
      } else {
        result_validity.Reset(count);
      }
    }
    return result_validity;
  }

  template<typename FUNC>
  [[gnu::always_inline]] static inline void ForEachValidRow(
    const ValidityMask& validity, idx_t begin, idx_t end, FUNC&& execute_row) {
    for (auto row = begin; row < end;) {
      const auto validity_entry =
        validity.GetValidityEntry(row / ValidityMask::BITS_PER_VALUE);
      const auto start = row;
      const auto next =
        std::min<idx_t>(start + ValidityMask::BITS_PER_VALUE, end);
      if (ValidityMask::AllValid(validity_entry)) {
        for (; row < next; row++) {
          execute_row(row);
        }
      } else if (ValidityMask::NoneValid(validity_entry)) {
        row = next;
      } else {
        for (; row < next; row++) {
          if (ValidityMask::RowIsValid(validity_entry, row - start)) {
            execute_row(row);
          }
        }
      }
    }
  }

  template<typename ADAPTER>
  static constexpr bool TAKES_BATCHES = requires { &ADAPTER::Batch; };

  template<typename INPUT_TYPE>
  static bool GatherBatch(const INPUT_TYPE* input_data,
                          const SelectionVector& sel,
                          const ValidityMask& validity, idx_t begin, idx_t end,
                          INPUT_TYPE* values) {
    auto first = begin;
    while (first < end && !validity.RowIsValid(first)) {
      first++;
    }
    if (first == end) {
      return false;
    }
    const auto filler = input_data[sel.get_index(first)];
    for (auto row = begin; row < end; row++) {
      values[row - begin] = input_data[sel.get_index(row)];
    }
    for (auto word = begin; word < end; word += ValidityMask::BITS_PER_VALUE) {
      const auto entry =
        validity.GetValidityEntry(word / ValidityMask::BITS_PER_VALUE);
      const auto size =
        std::min<idx_t>(ValidityMask::BITS_PER_VALUE, end - word);
      for (idx_t i = 0; i < size; i++) {
        auto& value = values[word - begin + i];
        value = ValidityMask::RowIsValid(entry, i) ? value : filler;
      }
    }
    return true;
  }

  template<typename RESULT_TYPE, typename INPUT_TYPE, typename ADAPTER>
  static void ExecuteBatches(const INPUT_TYPE* input_data,
                             const SelectionVector& sel,
                             RESULT_TYPE* result_data, idx_t count,
                             ValidityMask& result_validity, ADAPTER& adapter) {
    static_assert(BATCH_SIZE % ValidityMask::BITS_PER_VALUE == 0);
    static constexpr idx_t MAX_REFUSALS = 2;
    std::array<INPUT_TYPE, BATCH_SIZE> gathered;
    idx_t refusals = 0;
    for (idx_t begin = 0; begin < count; begin += BATCH_SIZE) {
      const auto end = std::min<idx_t>(begin + BATCH_SIZE, count);
      const auto entries = ValidityMask::EntryCount(end);
      bool has_null = false;
      for (auto entry_idx = begin / ValidityMask::BITS_PER_VALUE;
           entry_idx < entries; entry_idx++) {
        has_null |=
          !ValidityMask::AllValid(result_validity.GetValidityEntry(entry_idx));
      }
      auto values = input_data + begin;
      if (has_null || sel.IsSet()) {
        if (!GatherBatch(input_data, sel, result_validity, begin, end,
                         gathered.data())) {
          continue;
        }
        values = gathered.data();
      }
      if (refusals < MAX_REFUSALS &&
          adapter.Batch(values, end - begin, result_data + begin)) {
        refusals = 0;
        continue;
      }
      refusals++;
      ForEachValidRow(result_validity, begin, end,
                      [&](idx_t row) __attribute__((always_inline)) {
                        result_data[row] = adapter.Operation(
                          result_validity, row, values[row - begin]);
                      });
    }
  }

  static bool PrepareGenericResultValidity(const UnifiedVectorFormat* formats,
                                           idx_t format_count, Vector& result,
                                           idx_t count,
                                           bool preserve_result_validity,
                                           bool adds_nulls);

  template<bool PRESERVE_RESULT_VALIDITY, uint64_t CONSTANT_MASK,
           typename RESULT_TYPE, typename ADAPTER, typename... ARGS,
           size_t... Is>
  static void ExecuteFlat(const std::array<VectorRef, sizeof...(ARGS)>& inputs,
                          Vector& result, idx_t count, ADAPTER& adapter,
                          std::index_sequence<Is...> indices) {
    result.SetVectorType(VectorType::FLAT_VECTOR);
    if (result.size() != count) {
      FlatVector::SetSize(result, count);
    }
    auto result_data = FlatVector::GetDataMutable<RESULT_TYPE>(result);
    auto input_data =
      std::make_tuple(FlatVector::GetData<ARGS>(inputs[Is].get())...);
    auto& result_validity =
      PrepareFlatResultValidity<ADAPTER::ADDS_NULLS, PRESERVE_RESULT_VALIDITY,
                                CONSTANT_MASK>(inputs, result, count, indices);

#ifdef DEBUG
    auto assert_restrict = [&](auto input_index) {
      constexpr idx_t INPUT_INDEX = decltype(input_index)::value;
      if constexpr (!(CONSTANT_MASK & (uint64_t(1) << INPUT_INDEX))) {
        const void* data = std::get<INPUT_INDEX>(input_data);
        const void* end = std::get<INPUT_INDEX>(input_data) + count;
        D_ASSERT(end <= result_data || result_data + count <= data);
      }
    };
    (assert_restrict(std::integral_constant<idx_t, Is>{}), ...);
#endif

    if constexpr (TAKES_BATCHES<ADAPTER>) {
      static_assert(sizeof...(ARGS) == 1);
      ExecuteBatches(std::get<0>(input_data),
                     *FlatVector::IncrementalSelectionVector(), result_data,
                     count, result_validity, adapter);
    } else {
      const auto execute_row = [&](idx_t row) __attribute__((always_inline)) {
        result_data[row] = adapter.Operation(
          result_validity, row,
          std::get<Is>(input_data)[InputIndex<Is, CONSTANT_MASK>(row)]...);
      };
      if (result_validity.CanHaveNull()) {
        ForEachValidRow(result_validity, 0, count, execute_row);
      } else {
        for (idx_t row = 0; row < count; row++) {
          execute_row(row);
        }
      }
    }
  }

  template<typename RESULT_TYPE, typename ADAPTER, typename... ARGS,
           size_t... Is>
  static void ExecuteConstant(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs, Vector& result,
    idx_t count, bool input_is_null, ADAPTER& adapter,
    std::index_sequence<Is...>) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    if (result.size() != count) {
      FlatVector::SetSize(result, count);
    }
    if (input_is_null) {
      ConstantVector::SetNull(result, true);
      return;
    }
    auto& result_validity = ConstantVector::Validity(result);
    result_validity.SetValid(0);
    auto result_data = ConstantVector::GetData<RESULT_TYPE>(result);
    result_data[0] = adapter.Operation(
      result_validity, 0, *ConstantVector::GetData<ARGS>(inputs[Is].get())...);
  }

  enum class Selected : uint8_t {
    NEITHER,
    LEFT,
    RIGHT,
    LEFT_BESIDE_CONSTANT,
    RIGHT_BESIDE_CONSTANT,
    TOGETHER,
    EACH,
  };

  template<typename... ARGS>
  static constexpr bool HAS_TEXT = (std::is_same_v<ARGS, string_t> || ...);

  template<typename... ARGS>
  using SelectedAxis = std::conditional_t<
    HAS_TEXT<ARGS...>,
    irs::ArrayAxis<std::array{Selected::NEITHER, Selected::LEFT,
                              Selected::RIGHT, Selected::EACH}>,
    irs::EnumAxis<Selected>>;

  template<typename... ARGS>
  static Selected SelectedInputs(
    const std::array<VectorRef, 2>& inputs,
    const std::array<UnifiedVectorFormat, 2>& formats) {
    const auto* const left = formats[0].sel->data();
    const auto* const right = formats[1].sel->data();
    if (!left || !right) {
      return left    ? Selected::LEFT
             : right ? Selected::RIGHT
                     : Selected::NEITHER;
    }
    if constexpr (HAS_TEXT<ARGS...>) {
      return Selected::EACH;
    } else {
      if (left == right) {
        return Selected::TOGETHER;
      }
      const auto is_constant = [](const Vector& input) {
        return input.GetVectorType() == VectorType::CONSTANT_VECTOR;
      };
      return is_constant(inputs[0])   ? Selected::RIGHT_BESIDE_CONSTANT
             : is_constant(inputs[1]) ? Selected::LEFT_BESIDE_CONSTANT
                                      : Selected::EACH;
    }
  }

  struct InputRows {
    idx_t left;
    idx_t right;
  };

  template<Selected SELECTED>
  static InputRows RowsAt(const sel_t* left, const sel_t* right, idx_t row) {
    if constexpr (SELECTED == Selected::NEITHER) {
      return {row, row};
    } else if constexpr (SELECTED == Selected::LEFT) {
      return {left[row], row};
    } else if constexpr (SELECTED == Selected::RIGHT) {
      return {row, right[row]};
    } else if constexpr (SELECTED == Selected::LEFT_BESIDE_CONSTANT) {
      return {left[row], 0};
    } else if constexpr (SELECTED == Selected::RIGHT_BESIDE_CONSTANT) {
      return {0, right[row]};
    } else if constexpr (SELECTED == Selected::TOGETHER) {
      return {left[row], left[row]};
    } else {
      return {left[row], right[row]};
    }
  }

  template<bool CAN_HAVE_NULL, Selected SELECTED, typename RESULT_TYPE,
           typename ADAPTER, typename LEFT_TYPE, typename RIGHT_TYPE>
  static void ExecuteGenericBinary(
    const LEFT_TYPE* IRS_RESTRICT left_data,
    const RIGHT_TYPE* IRS_RESTRICT right_data,
    const std::array<UnifiedVectorFormat, 2>& formats,
    RESULT_TYPE* IRS_RESTRICT result_data, idx_t count,
    ValidityMask& result_validity, ADAPTER& adapter) {
    const auto* const left_selection = formats[0].sel->data();
    const auto* const right_selection = formats[1].sel->data();
    const auto* const left_validity = formats[0].validity.GetData();
    const auto* const right_validity = formats[1].validity.GetData();
    const auto is_valid = [](const validity_t* validity,
                             idx_t row) IRS_FORCE_INLINE {
      return !validity || ValidityMask::RowIsValid(
                            validity[row / ValidityMask::BITS_PER_VALUE],
                            row % ValidityMask::BITS_PER_VALUE);
    };
    for (idx_t row = 0; row < count; row++) {
      const auto [left, right] =
        RowsAt<SELECTED>(left_selection, right_selection, row);
      if (!CAN_HAVE_NULL ||
          (is_valid(left_validity, left) && is_valid(right_validity, right))) {
        result_data[row] = adapter.Operation(
          result_validity, row, left_data[left], right_data[right]);
      } else {
        result_validity.SetInvalid(row);
      }
    }
  }

  template<bool SPECIALIZE_GENERIC_SELECTIONS, bool PRESERVE_RESULT_VALIDITY,
           typename RESULT_TYPE, typename ADAPTER, typename... ARGS,
           size_t... Is>
  static void ExecuteGeneric(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs, Vector& result,
    idx_t count, ADAPTER& adapter, std::index_sequence<Is...>) {
    constexpr idx_t N = sizeof...(ARGS);
    std::array<UnifiedVectorFormat, N> formats;
    for (idx_t i = 0; i < N; i++) {
      inputs[i].get().ToUnifiedFormat(formats[i]);
    }
    auto input_data =
      std::make_tuple(UnifiedVectorFormat::GetData<ARGS>(formats[Is])...);
    result.SetVectorType(VectorType::FLAT_VECTOR);
    if (result.size() != count) {
      FlatVector::SetSize(result, count);
    }
    auto result_data = FlatVector::GetDataMutable<RESULT_TYPE>(result);
    auto& result_validity = FlatVector::ValidityMutable(result);
    auto inputs_can_have_null = PrepareGenericResultValidity(
      formats.data(), N, result, count, PRESERVE_RESULT_VALIDITY,
      ADAPTER::ADDS_NULLS);

    if constexpr (TAKES_BATCHES<ADAPTER>) {
      static_assert(N == 1);
      if (inputs_can_have_null) {
        result_validity.CopySel(formats[0].validity, *formats[0].sel, 0, 0,
                                count);
      }
      ExecuteBatches(std::get<0>(input_data), *formats[0].sel, result_data,
                     count, result_validity, adapter);
    } else if constexpr (SPECIALIZE_GENERIC_SELECTIONS && N == 2) {
      irs::Resolve(
        inputs_can_have_null, [&]<bool CAN_HAVE_NULL> IRS_FORCE_INLINE {
          irs::Resolve<SelectedAxis<ARGS...>>(
            SelectedInputs<ARGS...>(inputs, formats),
            [&]<Selected SELECTED> IRS_FORCE_INLINE {
              ExecuteGenericBinary<CAN_HAVE_NULL, SELECTED>(
                std::get<0>(input_data), std::get<1>(input_data), formats,
                result_data, count, result_validity, adapter);
            });
        });
    } else if (inputs_can_have_null) {
      for (idx_t row = 0; row < count; row++) {
        std::array<idx_t, N> input_indices = {
          {formats[Is].sel->get_index(row)...}};
        if ((... && formats[Is].validity.RowIsValid(input_indices[Is]))) {
          result_data[row] =
            adapter.Operation(result_validity, row,
                              std::get<Is>(input_data)[input_indices[Is]]...);
        } else {
          result_validity.SetInvalid(row);
        }
      }
    } else {
      for (idx_t row = 0; row < count; row++) {
        result_data[row] = adapter.Operation(
          result_validity, row,
          std::get<Is>(input_data)[formats[Is].sel->get_index(row)]...);
      }
    }
  }

  template<typename POLICY, typename RESULT_TYPE, typename ADAPTER,
           typename... ARGS, size_t... Is>
  static void ExecuteInternal(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs, Vector& result,
    idx_t count, ADAPTER& adapter, std::index_sequence<Is...> indices) {
    constexpr idx_t N = sizeof...(ARGS);
    static_assert(N > 0, "ScalarExecutor requires at least one input");
    auto profile = GetInputProfile(inputs, indices);
    if (profile.all_constant) {
      ExecuteConstant<RESULT_TYPE, ADAPTER, ARGS...>(
        inputs, result, count, profile.any_constant_null, adapter, indices);
      return;
    }
    if constexpr (POLICY::SPECIALIZE_FLAT && N <= 3) {
      if (profile.all_flat_or_constant) {
        if (profile.any_constant_null) {
          result.SetVectorType(VectorType::CONSTANT_VECTOR);
          if (result.size() != count) {
            FlatVector::SetSize(result, count);
          }
          ConstantVector::SetNull(result, true);
          return;
        }
        irs::Resolve<MaskAxis<FLAT_MASKS<N>>>(
          profile.constant_mask, [&]<uint64_t CONSTANT_MASK> IRS_FORCE_INLINE {
            ExecuteFlat<POLICY::PRESERVE_RESULT_VALIDITY, CONSTANT_MASK,
                        RESULT_TYPE, ADAPTER, ARGS...>(inputs, result, count,
                                                       adapter, indices);
          });
        return;
      }
    }
    ExecuteGeneric<POLICY::SPECIALIZE_GENERIC_SELECTIONS,
                   POLICY::PRESERVE_RESULT_VALIDITY, RESULT_TYPE, ADAPTER,
                   ARGS...>(inputs, result, count, adapter, indices);
  }

  template<uint64_t CONSTANT_MASK, typename... ARGS, typename MATCH,
           size_t... Is>
  IRS_NO_INLINE static RowMask MatchRows(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs, idx_t count,
    const MATCH& match, std::index_sequence<Is...>) {
    static constexpr bool ANY_BITS = (... && COMPARES_ANY_BITS<ARGS>);
    static constexpr bool COLLECT_BITS =
      (... && (sizeof(ARGS) != 1 && sizeof(ARGS) != 4));
    std::array<UnifiedVectorFormat, sizeof...(ARGS)> formats;
    (inputs[Is].get().ToUnifiedFormat(formats[Is]), ...);
    const auto input_data =
      std::make_tuple(UnifiedVectorFormat::GetData<ARGS>(formats[Is])...);
    const std::array<const sel_t*, sizeof...(ARGS)> selections = {
      {formats[Is].sel->data()...}};
    const bool can_have_null = (... || formats[Is].validity.CanHaveNull());
    const bool has_selection =
      (... || (!(CONSTANT_MASK >> Is & 1) && selections[Is]));
    auto rows = irs::Resolve(has_selection, [&]<bool HAS_SELECTION> {
      return RowMask::Of<COLLECT_BITS>(count, [&](idx_t row) IRS_FORCE_INLINE {
        const std::array<idx_t, sizeof...(ARGS)> at = {
          {(CONSTANT_MASK >> Is & 1           ? 0
            : HAS_SELECTION && selections[Is] ? selections[Is][row]
                                              : row)...}};
        return (ANY_BITS || !can_have_null ||
                (... && formats[Is].validity.RowIsValid(at[Is]))) &&
               match(std::get<Is>(input_data)[at[Is]]...);
      });
    });
    for (idx_t input = 0; ANY_BITS && input < formats.size(); input++) {
      if (!(CONSTANT_MASK >> input & 1)) {
        rows.KeepValid(formats[input]);
      }
    }
    return rows;
  }

 public:
  template<typename POLICY, typename RESULT_TYPE, typename ADAPTER,
           typename... ARGS>
  static void Execute(const std::array<VectorRef, sizeof...(ARGS)>& inputs,
                      Vector& result, idx_t count, ADAPTER& adapter) {
    ExecuteInternal<POLICY, RESULT_TYPE, ADAPTER, ARGS...>(
      inputs, result, count, adapter, std::index_sequence_for<ARGS...>{});
  }

  template<typename... ARGS, typename MATCH>
  static RowMask Match(const std::array<VectorRef, sizeof...(ARGS)>& inputs,
                       idx_t count, const MATCH& match) {
    const auto indices = std::index_sequence_for<ARGS...>{};
    const auto profile = GetInputProfile(inputs, indices);
    if (profile.any_constant_null) {
      return RowMask(count, false);
    }
    if (profile.all_constant) {
      return RowMask(count,
                     MatchRows<0, ARGS...>(inputs, 1, match, indices).Any());
    }
    if constexpr (sizeof...(ARGS) == 2) {
      if (profile.constant_mask == 1) {
        return MatchRows<1, ARGS...>(inputs, count, match, indices);
      }
      if (profile.constant_mask == 2) {
        return MatchRows<2, ARGS...>(inputs, count, match, indices);
      }
    }
    if constexpr (sizeof...(ARGS) == 3) {
      if (profile.constant_mask == 6) {
        return MatchRows<6, ARGS...>(inputs, count, match, indices);
      }
    }
    return MatchRows<0, ARGS...>(inputs, count, match, indices);
  }
};

}  // namespace duckdb
