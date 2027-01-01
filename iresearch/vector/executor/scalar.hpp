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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <functional>
#include <limits>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/types/civil_days.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_range.hpp"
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

  template<typename ADAPTER>
  static constexpr bool TAKES_BATCHES = requires { &ADAPTER::Batch; };

<<<<<<< HEAD
  template<typename T>
  static constexpr bool HAS_UNUSUAL_VALUES =
    std::is_same_v<T, date_t> || std::is_same_v<T, timestamp_t> ||
    std::is_same_v<T, timestamp_tz_t>;

  template<typename T>
  static bool IsUsual(const T& value) {
    if constexpr (std::is_same_v<T, date_t>) {
      return irs::civil::IsDayOfFourDigitYear(value.days);
    } else if constexpr (HAS_UNUSUAL_VALUES<T>) {
      return irs::civil::IsFourDigitYear(value.value);
    } else {
      return true;
    }
  }

  enum class BatchSource : uint8_t {
    FLAT,
    CONSTANT,
    SELECTED,
  };

  template<typename INPUT_TYPE, BatchSource SOURCE>
  struct BatchRows {
    const INPUT_TYPE& operator[](idx_t row) const {
      if constexpr (SOURCE == BatchSource::CONSTANT) {
        return *data;
      } else if constexpr (SOURCE == BatchSource::FLAT) {
        return data[row];
      } else {
        return data[selection ? selection[row] : row];
      }
    }

    const INPUT_TYPE* data;
    const sel_t* selection;
  };

  template<typename INPUT_TYPE, BatchSource SOURCE>
  class BatchInput {
   public:
    using Type = INPUT_TYPE;

    BatchInput(const INPUT_TYPE* data, const SelectionVector& sel,
               bool is_constant, idx_t count)
      : rows{data, sel.data()}, is_constant(is_constant) {
      if (is_constant) {
        std::fill_n(values.data(), std::min(count, BATCH_SIZE), *data);
      }
    }

    BatchRows<INPUT_TYPE, SOURCE> Rows() const { return rows; }

    const INPUT_TYPE* KeepUsual(const INPUT_TYPE* loaded,
                                const std::array<bool, BATCH_SIZE>& usual,
                                idx_t size, idx_t first_usual) {
      if (!is_constant) {
        const auto filler = loaded[first_usual];
        for (idx_t i = 0; i < size; i++) {
          values[i] = usual[i] ? loaded[i] : filler;
        }
      }
      return values.data();
    }

    const INPUT_TYPE* Load(const ValidityMask& validity, idx_t begin, idx_t end,
                           idx_t first_valid) {
      if (is_constant) {
        return values.data();
      }
      if (first_valid == NO_NULLS && !rows.selection) {
        return rows.data + begin;
      }
      for (auto row = begin; row < end; row++) {
        values[row - begin] = rows[row];
      }
      if (first_valid != NO_NULLS) {
        FillNulls(validity, begin, end, rows[first_valid]);
      }
      return values.data();
    }

   private:
    void FillNulls(const ValidityMask& validity, idx_t begin, idx_t end,
                   const INPUT_TYPE filler) {
      for (const auto [row, size, valid] :
           ValidityWords(validity, begin, end)) {
        for (idx_t i = 0; i < size; i++) {
          auto& value = values[row - begin + i];
          value = ValidityMask::RowIsValid(valid, i) ? value : filler;
        }
      }
    }

    const BatchRows<INPUT_TYPE, SOURCE> rows;
    const bool is_constant;
    std::array<INPUT_TYPE, BATCH_SIZE> values;
  };

  static constexpr idx_t NO_NULLS = std::numeric_limits<idx_t>::max();

  static idx_t FirstValidRow(const ValidityMask& validity, idx_t begin,
                             idx_t end) {
    for (const auto [row, rows, valid] : ValidityWords(validity, begin, end)) {
      if (valid) {
        return row + std::countr_zero(valid);
      }
    }
    return end;
  }

  template<typename RESULT_TYPE, typename ADAPTER, typename... ROWS>
  IRS_NO_INLINE static void ExecuteRows(RESULT_TYPE* result_data, idx_t begin,
                                        idx_t end, const validity_t* valid,
                                        ValidityMask& result_validity,
                                        ADAPTER& adapter, const ROWS... rows) {
    static constexpr idx_t WORD = ValidityMask::BITS_PER_VALUE;
    const auto execute_row = [&](idx_t row) __attribute__((always_inline)) {
      result_data[row] = adapter.Operation(result_validity, row, rows[row]...);
    };
    if (!valid) {
      for (auto row = begin; row < end; row++) {
        execute_row(row);
      }
      return;
    }
    for (auto first = begin; first < end; first += WORD) {
      const auto last = std::min(first + WORD, end);
      const auto entry = valid[(first - begin) / WORD];
      if (ValidityMask::AllValid(entry)) {
        for (auto row = first; row < last; row++) {
          execute_row(row);
        }
        continue;
      }
      for (auto rest = entry & ValidityMask::EntryWithValidBits(last - first);
           rest != 0; rest &= rest - 1) {
        execute_row(first + std::countr_zero(rest));
      }
    }
  }

  template<typename RESULT_TYPE, typename ADAPTER, typename... INPUTS>
  static void ExecuteBatches(RESULT_TYPE* result_data, idx_t count,
                             ValidityMask& result_validity, ADAPTER& adapter,
                             INPUTS&&... inputs) {
    static constexpr idx_t WORD = ValidityMask::BITS_PER_VALUE;
    static_assert(BATCH_SIZE % WORD == 0);
    static constexpr idx_t MIN_VALID_SHARE = 16;
    static constexpr idx_t SAMPLED_ROWS = 32;
    static constexpr bool CAN_BE_UNUSUAL =
      (HAS_UNUSUAL_VALUES<typename std::remove_cvref_t<INPUTS>::Type> || ...);
    const auto too_many = [](idx_t unusual, idx_t rows) {
      return unusual * 8 > rows * 5;
    };
    const auto execute_rows = [&](const validity_t* rows, idx_t begin,
                                  idx_t end) {
      ExecuteRows(result_data, begin, end, rows, result_validity, adapter,
                  inputs.Rows()...);
    };
    const auto execute_valid_rows = [&](idx_t begin, idx_t end) {
      const auto* const valid = result_validity.GetData();
      execute_rows(valid ? valid + begin / WORD : nullptr, begin, end);
    };
    if constexpr (CAN_BE_UNUSUAL) {
      idx_t sampled = 0;
      idx_t unusual = 0;
      for (idx_t row = 0; row < std::min(count, SAMPLED_ROWS); row++) {
        if (result_validity.RowIsValid(row)) {
          sampled++;
          unusual += !(IsUsual(inputs.Rows()[row]) & ...);
        }
      }
      if (too_many(unusual, sampled)) {
        execute_valid_rows(0, count);
        return;
      }
    }
    for (idx_t begin = 0; begin < count; begin += BATCH_SIZE) {
      const auto end = std::min<idx_t>(begin + BATCH_SIZE, count);
      const auto size = end - begin;
      const auto valid = result_validity.CountValid(begin, end);
      if (valid * MIN_VALID_SHARE <= size) {
        execute_valid_rows(begin, end);
        continue;
      }
      const auto first_valid =
        valid == size ? NO_NULLS : FirstValidRow(result_validity, begin, end);
      const auto takes = [&](const auto*... values) {
        return adapter.Batch(values..., size, result_data + begin);
      };
      const auto values =
        std::tuple{inputs.Load(result_validity, begin, end, first_valid)...};
      if (std::apply(takes, values)) {
        continue;
      }
      if constexpr (CAN_BE_UNUSUAL) {
        std::array<bool, BATCH_SIZE> usual;
        usual.fill(true);
        std::apply(
          [&](const auto*... data) {
            for (idx_t i = 0; i < size; i++) {
              usual[i] = (IsUsual(data[i]) & ...);
            }
          },
          values);
        std::array<validity_t, BATCH_SIZE / WORD> rows;
        idx_t unusual = 0;
        for (idx_t word = 0; word * WORD < size; word++) {
          const auto flags =
            irs::simd::Load<irs::simd::U8x64>(usual.data() + word * WORD);
          rows[word] = irs::simd::MoveMask(flags == uint8_t{0}) &
                       result_validity.GetValidityEntry(begin / WORD + word);
          unusual += std::popcount(rows[word]);
        }
        if (unusual != 0 && !too_many(unusual, valid)) {
          const auto first_usual =
            static_cast<idx_t>(absl::c_find(usual, true) - usual.begin());
          const auto kept = std::apply(
            [&](const auto*... data) {
              return std::tuple{
                inputs.KeepUsual(data, usual, size, first_usual)...};
            },
            values);
          if (std::apply(takes, kept)) {
            execute_rows(rows.data(), begin, end);
            continue;
          }
        }
      }
      execute_valid_rows(begin, count);
      return;
=======
  template<typename INPUT_TYPE>
  IRS_NO_INLINE static bool GatherBatch(const INPUT_TYPE* input_data,
                                        const SelectionVector& sel,
                                        const ValidityMask& validity,
                                        idx_t begin, idx_t end,
                                        INPUT_TYPE* values) {
    static constexpr idx_t FEW_VALUES = BATCH_SIZE / 16;
    if (validity.CountValid(begin, end) <= FEW_VALUES) {
      return false;
    }
    auto first = begin;
    while (!validity.RowIsValid(first)) {
      first++;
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
      if (refusals < MAX_REFUSALS) {
        auto values = input_data + begin;
        if (sel.IsSet() || !result_validity.CheckAllValid(end, begin)) {
          values = GatherBatch(input_data, sel, result_validity, begin, end,
                               gathered.data())
                     ? gathered.data()
                     : nullptr;
        }
        if (values) {
          if (adapter.Batch(values, end - begin, result_data + begin)) {
            refusals = 0;
            continue;
          }
          refusals++;
        }
      }
      result_validity.ForEachValidRow(
        begin, end, [&](idx_t row) IRS_FORCE_INLINE {
          result_data[row] = adapter.Operation(result_validity, row,
                                               input_data[sel.get_index(row)]);
        });
>>>>>>> origin/main
    }
  }

  template<uint64_t CONSTANT_MASK, size_t N, size_t... Is>
  static inline ValidityMask PrepareFlatInputValidity(
    const std::array<VectorRef, N>& inputs, idx_t count,
    std::index_sequence<Is...>) {
    ValidityMask result(count);
    bool initialized = false;
    auto combine = [&](auto input_index) {
      constexpr idx_t INPUT_INDEX = decltype(input_index)::value;
      if constexpr (!(CONSTANT_MASK & (uint64_t(1) << INPUT_INDEX))) {
        auto& input_validity = FlatVector::Validity(inputs[INPUT_INDEX].get());
        if (!initialized) {
          result.Initialize(input_validity);
          initialized = true;
        } else {
          result.Combine(input_validity, count);
        }
      }
    };
    (combine(std::integral_constant<idx_t, Is>{}), ...);
    return result;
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
      ExecuteBatches(
        result_data, count, result_validity, adapter,
        BatchInput<ARGS, (CONSTANT_MASK >> Is & 1) != 0 ? BatchSource::CONSTANT
                                                        : BatchSource::FLAT>(
          std::get<Is>(input_data), *FlatVector::IncrementalSelectionVector(),
          CONSTANT_MASK >> Is & 1, count)...);
    } else {
      const auto execute_row = [&](idx_t row) __attribute__((always_inline)) {
        result_data[row] = adapter.Operation(
          result_validity, row,
          std::get<Is>(input_data)[InputIndex<Is, CONSTANT_MASK>(row)]...);
      };
      if (result_validity.CanHaveNull()) {
        result_validity.ForEachValidRow(0, count, execute_row);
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
      if (inputs_can_have_null) {
        result_validity.CopySel(formats[0].validity, *formats[0].sel, 0, 0,
                                count);
      }
      for (idx_t input = 1; input < N; input++) {
        const auto& format = formats[input];
        if (!format.validity.CanHaveNull()) {
          continue;
        }
        for (idx_t row = 0; row < count; row++) {
          if (!format.validity.RowIsValid(format.sel->get_index(row))) {
            result_validity.SetInvalid(row);
          }
        }
      }
      ExecuteBatches(
        result_data, count, result_validity, adapter,
        BatchInput<ARGS, BatchSource::SELECTED>(
          std::get<Is>(input_data), *formats[Is].sel,
          inputs[Is].get().GetVectorType() == VectorType::CONSTANT_VECTOR,
          count)...);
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

  template<bool HAS_TRUE_SELECTION, bool HAS_FALSE_SELECTION>
  struct StaticSelectionSink {
    static_assert(HAS_TRUE_SELECTION || HAS_FALSE_SELECTION,
                  "A selection sink requires an output");

    StaticSelectionSink(SelectionVector* true_selection_p,
                        SelectionVector* false_selection_p)
      : true_selection(true_selection_p ? true_selection_p->data() : nullptr),
        false_selection(false_selection_p ? false_selection_p->data()
                                          : nullptr) {
      D_ASSERT(!HAS_TRUE_SELECTION || true_selection);
      D_ASSERT(!HAS_FALSE_SELECTION || false_selection);
    }

    inline void Append(bool comparison_result, idx_t result_idx) {
      if constexpr (HAS_TRUE_SELECTION) {
        true_selection[true_count] = UnsafeNumericCast<sel_t>(result_idx);
        true_count += comparison_result;
      }
      if constexpr (HAS_FALSE_SELECTION) {
        false_selection[false_count] = UnsafeNumericCast<sel_t>(result_idx);
        false_count += !comparison_result;
      }
    }

    inline void AppendInvalidRange(const SelectionVector& sel, idx_t start,
                                   idx_t end) {
      if constexpr (HAS_FALSE_SELECTION) {
        for (idx_t row = start; row < end; row++) {
          false_selection[false_count++] =
            UnsafeNumericCast<sel_t>(sel.get_index(row));
        }
      }
    }

    idx_t FillConstant(bool comparison_result, const SelectionVector& sel,
                       idx_t count) {
      if (comparison_result) {
        if constexpr (HAS_TRUE_SELECTION) {
          for (idx_t row = 0; row < count; row++) {
            true_selection[row] = UnsafeNumericCast<sel_t>(sel.get_index(row));
          }
          true_count = count;
        }
      } else if constexpr (HAS_FALSE_SELECTION) {
        for (idx_t row = 0; row < count; row++) {
          false_selection[row] = UnsafeNumericCast<sel_t>(sel.get_index(row));
        }
        false_count = count;
      }
      return Result(count);
    }

    inline idx_t Result(idx_t count) const {
      if constexpr (HAS_TRUE_SELECTION) {
        return true_count;
      } else {
        return count - false_count;
      }
    }

    sel_t* true_selection;
    sel_t* false_selection;
    idx_t true_count = 0;
    idx_t false_count = 0;
  };

  struct RuntimeSelectionSink {
    RuntimeSelectionSink(SelectionVector* true_selection_p,
                         SelectionVector* false_selection_p)
      : true_selection(true_selection_p), false_selection(false_selection_p) {}

    inline void Append(bool comparison_result, idx_t result_idx) {
      if (true_selection) {
        true_selection->set_index(true_count, result_idx);
        true_count += comparison_result;
      }
      if (false_selection) {
        false_selection->set_index(false_count, result_idx);
        false_count += !comparison_result;
      }
    }

    inline void AppendInvalidRange(const SelectionVector& sel, idx_t start,
                                   idx_t end) {
      if (false_selection) {
        for (idx_t row = start; row < end; row++) {
          false_selection->set_index(false_count++, sel.get_index(row));
        }
      }
    }

    idx_t FillConstant(bool comparison_result, const SelectionVector& sel,
                       idx_t count) {
      if (comparison_result) {
        if (true_selection) {
          for (idx_t row = 0; row < count; row++) {
            true_selection->set_index(row, sel.get_index(row));
          }
          true_count = count;
        }
      } else if (false_selection) {
        for (idx_t row = 0; row < count; row++) {
          false_selection->set_index(row, sel.get_index(row));
        }
        false_count = count;
      }
      return Result(count);
    }

    idx_t Result(idx_t count) const {
      return true_selection ? true_count : count - false_count;
    }

    SelectionVector* true_selection;
    SelectionVector* false_selection;
    idx_t true_count = 0;
    idx_t false_count = 0;
  };

  template<bool NO_NULL, typename ADAPTER, typename... ARGS>
  static inline bool SelectOperation(ADAPTER& adapter, const ARGS&... args) {
    if constexpr (NO_NULL) {
      return adapter.OperationNoNull(args...);
    } else {
      return adapter.Operation(args...);
    }
  }

  template<typename SINK, typename ADAPTER, typename... ARGS, size_t... Is>
  static idx_t SelectConstant(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs,
    const SelectionVector& sel, idx_t count, const SINK& sink, ADAPTER& adapter,
    std::index_sequence<Is...>) {
    auto local_sink = sink;
    bool comparison_result =
      adapter.Operation(*ConstantVector::GetData<ARGS>(inputs[Is].get())...);
    return local_sink.FillConstant(comparison_result, sel, count);
  }

  template<uint64_t CONSTANT_MASK, typename SINK, typename ADAPTER,
           typename... ARGS, size_t... Is>
  static idx_t SelectFlatLoop(const std::tuple<const ARGS*...>& input_data,
                              const ValidityMask& input_validity,
                              const SelectionVector& sel, idx_t count,
                              const SINK& sink, ADAPTER& adapter,
                              std::index_sequence<Is...>) {
    auto local_sink = sink;
    idx_t base_idx = 0;
    auto entry_count = ValidityMask::EntryCount(count);
    for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
      auto validity_entry = input_validity.GetValidityEntry(entry_idx);
      auto next =
        std::min<idx_t>(base_idx + ValidityMask::BITS_PER_VALUE, count);
      if (ValidityMask::AllValid(validity_entry)) {
        for (; base_idx < next; base_idx++) {
          auto result_idx = sel.get_index(base_idx);
          bool comparison_result = adapter.Operation(std::get<Is>(
            input_data)[InputIndex<Is, CONSTANT_MASK>(base_idx)]...);
          local_sink.Append(comparison_result, result_idx);
        }
      } else if (ValidityMask::NoneValid(validity_entry)) {
        local_sink.AppendInvalidRange(sel, base_idx, next);
        base_idx = next;
      } else {
        auto start = base_idx;
        for (; base_idx < next; base_idx++) {
          auto result_idx = sel.get_index(base_idx);
          bool comparison_result =
            ValidityMask::RowIsValid(validity_entry, base_idx - start) &&
            adapter.Operation(std::get<Is>(
              input_data)[InputIndex<Is, CONSTANT_MASK>(base_idx)]...);
          local_sink.Append(comparison_result, result_idx);
        }
      }
    }
    return local_sink.Result(count);
  }

  template<uint64_t CONSTANT_MASK, typename SINK, typename ADAPTER,
           typename... ARGS, size_t... Is>
  static idx_t SelectFlat(const std::array<VectorRef, sizeof...(ARGS)>& inputs,
                          const SelectionVector& sel, idx_t count,
                          const SINK& sink, ADAPTER& adapter,
                          std::index_sequence<Is...> indices) {
    auto input_data =
      std::make_tuple(FlatVector::GetData<ARGS>(inputs[Is].get())...);
    auto input_validity =
      PrepareFlatInputValidity<CONSTANT_MASK>(inputs, count, indices);
    return SelectFlatLoop<CONSTANT_MASK, SINK, ADAPTER, ARGS...>(
      input_data, input_validity, sel, count, sink, adapter, indices);
  }

  template<uint64_t MASKS, typename SINK, typename ADAPTER, typename... ARGS,
           size_t... Is>
  static idx_t SelectFlatOf(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs,
    const SelectionVector& sel, idx_t count, uint64_t constant_mask,
    const SINK& sink, ADAPTER& adapter, std::index_sequence<Is...> indices) {
    return irs::Resolve<MaskAxis<MASKS & FLAT_MASKS<sizeof...(ARGS)>>>(
      constant_mask, [&]<uint64_t CONSTANT_MASK> IRS_FORCE_INLINE {
        return SelectFlat<CONSTANT_MASK, SINK, ADAPTER, ARGS...>(
          inputs, sel, count, sink, adapter, indices);
      });
  }

  template<bool RIGHT_CONSTANT, bool CAN_HAVE_NULL, typename SINK,
           typename CONSTANT_TYPE, typename GENERIC_TYPE, typename ADAPTER>
  static idx_t SelectGenericConstantLoop(CONSTANT_TYPE constant,
                                         const GENERIC_TYPE* IRS_RESTRICT data,
                                         const SelectionVector& generic_sel,
                                         const ValidityMask& validity,
                                         const SelectionVector& sel,
                                         idx_t count, const SINK& sink,
                                         ADAPTER& adapter) {
    auto local_sink = sink;
    for (idx_t row = 0; row < count; row++) {
      auto result_idx = sel.get_index(row);
      auto generic_index = generic_sel.get_index(row);
      bool comparison_result =
        !CAN_HAVE_NULL || validity.RowIsValid(generic_index);
      if (comparison_result) {
        if constexpr (RIGHT_CONSTANT) {
          comparison_result =
            CAN_HAVE_NULL
              ? adapter.Operation(data[generic_index], constant)
              : adapter.OperationNoNull(data[generic_index], constant);
        } else {
          comparison_result =
            CAN_HAVE_NULL
              ? adapter.Operation(constant, data[generic_index])
              : adapter.OperationNoNull(constant, data[generic_index]);
        }
      }
      local_sink.Append(comparison_result, result_idx);
    }
    return local_sink.Result(count);
  }

  template<uint64_t CONSTANT_MASK, typename SINK, typename ADAPTER,
           typename LEFT_TYPE, typename RIGHT_TYPE>
  static idx_t SelectGenericConstant(const std::array<VectorRef, 2>& inputs,
                                     const SelectionVector& sel, idx_t count,
                                     const SINK& sink, ADAPTER& adapter) {
    static_assert(CONSTANT_MASK == 1 || CONSTANT_MASK == 2,
                  "Exactly one binary input must be constant");
    constexpr bool RIGHT_CONSTANT = CONSTANT_MASK == 2;
    using CONSTANT_TYPE =
      std::conditional_t<RIGHT_CONSTANT, RIGHT_TYPE, LEFT_TYPE>;
    using GENERIC_TYPE =
      std::conditional_t<RIGHT_CONSTANT, LEFT_TYPE, RIGHT_TYPE>;
    UnifiedVectorFormat format;
    inputs[!RIGHT_CONSTANT].get().ToUnifiedFormat(format);
    return irs::Resolve(
      format.validity.CanHaveNull(), [&]<bool CAN_HAVE_NULL> IRS_FORCE_INLINE {
        return SelectGenericConstantLoop<RIGHT_CONSTANT, CAN_HAVE_NULL>(
          *ConstantVector::GetData<CONSTANT_TYPE>(inputs[RIGHT_CONSTANT].get()),
          UnifiedVectorFormat::GetData<GENERIC_TYPE>(format), *format.sel,
          format.validity, sel, count, sink, adapter);
      });
  }

  template<bool NO_NULL, typename SINK, typename ADAPTER, typename... ARGS,
           size_t... Is>
  static idx_t SelectGenericLoop(
    std::tuple<const ARGS*...>& input_data,
    std::array<UnifiedVectorFormat, sizeof...(ARGS)>& formats,
    const SelectionVector& sel, idx_t count, const SINK& sink, ADAPTER& adapter,
    std::index_sequence<Is...>) {
    auto local_sink = sink;
    constexpr idx_t N = sizeof...(ARGS);
    for (idx_t row = 0; row < count; row++) {
      auto result_idx = sel.get_index(row);
      std::array<idx_t, N> input_indices = {
        {formats[Is].sel->get_index(row)...}};
      bool comparison_result =
        (NO_NULL ||
         (... && formats[Is].validity.RowIsValid(input_indices[Is]))) &&
        SelectOperation<NO_NULL>(
          adapter, std::get<Is>(input_data)[input_indices[Is]]...);
      local_sink.Append(comparison_result, result_idx);
    }
    return local_sink.Result(count);
  }

  template<typename SINK, typename ADAPTER, typename... ARGS, size_t... Is>
  static idx_t SelectGeneric(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs,
    const SelectionVector& sel, idx_t count, const SINK& sink, ADAPTER& adapter,
    std::index_sequence<Is...> indices) {
    std::array<UnifiedVectorFormat, sizeof...(ARGS)> formats;
    for (idx_t i = 0; i < sizeof...(ARGS); i++) {
      inputs[i].get().ToUnifiedFormat(formats[i]);
    }
    auto input_data =
      std::make_tuple(UnifiedVectorFormat::GetData<ARGS>(formats[Is])...);
    if ((... || formats[Is].validity.CanHaveNull())) {
      return SelectGenericLoop<false, SINK, ADAPTER, ARGS...>(
        input_data, formats, sel, count, sink, adapter, indices);
    }
    return SelectGenericLoop<true, SINK, ADAPTER, ARGS...>(
      input_data, formats, sel, count, sink, adapter, indices);
  }

  template<typename POLICY, typename SINK, typename ADAPTER, typename... ARGS,
           size_t... Is>
  static idx_t SelectInternal(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs,
    const SelectionVector& sel, idx_t count, const InputProfile& profile,
    const SINK& sink, ADAPTER& adapter, std::index_sequence<Is...> indices) {
    constexpr idx_t N = sizeof...(ARGS);
    if (profile.all_constant) {
      if (profile.any_constant_null) {
        auto local_sink = sink;
        return local_sink.FillConstant(false, sel, count);
      }
      return SelectConstant<SINK, ADAPTER, ARGS...>(inputs, sel, count, sink,
                                                    adapter, indices);
    }
    if constexpr (POLICY::SPECIALIZED_MASKS != 0 && N <= 3) {
      if (profile.all_flat_or_constant) {
        if (profile.any_constant_null) {
          auto local_sink = sink;
          return local_sink.FillConstant(false, sel, count);
        }
        if ((POLICY::SPECIALIZED_MASKS >> profile.constant_mask & 1) != 0) {
          return SelectFlatOf<POLICY::SPECIALIZED_MASKS, SINK, ADAPTER,
                              ARGS...>(
            inputs, sel, count, profile.constant_mask, sink, adapter, indices);
        }
      }
    }
    if constexpr (POLICY::SPECIALIZED_MASKS != 0 && N == 2) {
      if (profile.constant_mask != 0 && !profile.any_constant_null) {
        return irs::Resolve<MaskAxis<0b110>>(
          profile.constant_mask, [&]<uint64_t CONSTANT_MASK> IRS_FORCE_INLINE {
            return SelectGenericConstant<CONSTANT_MASK, SINK, ADAPTER, ARGS...>(
              inputs, sel, count, sink, adapter);
          });
      }
    }
    return SelectGeneric<SINK, ADAPTER, ARGS...>(inputs, sel, count, sink,
                                                 adapter, indices);
  }

  template<typename POLICY, typename ADAPTER, typename... ARGS, size_t... Is>
  static idx_t SelectOutputDispatch(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs,
    const SelectionVector& sel, idx_t count, SelectionVector* true_sel,
    SelectionVector* false_sel, const InputProfile& profile, ADAPTER& adapter,
    std::index_sequence<Is...> indices) {
    const auto select = [&](const auto& sink) IRS_FORCE_INLINE {
      return SelectInternal<POLICY, std::remove_cvref_t<decltype(sink)>,
                            ADAPTER, ARGS...>(inputs, sel, count, profile, sink,
                                              adapter, indices);
    };
    if constexpr (!POLICY::SPECIALIZE_OUTPUTS) {
      return select(RuntimeSelectionSink{true_sel, false_sel});
    } else {
      if (!false_sel) {
        return select(StaticSelectionSink<true, false>{true_sel, false_sel});
      }
      if (!true_sel) {
        return select(StaticSelectionSink<false, true>{true_sel, false_sel});
      }
      return select(StaticSelectionSink<true, true>{true_sel, false_sel});
    }
  }

  template<typename POLICY, typename ADAPTER, typename... ARGS, size_t... Is>
  IRS_NO_INLINE static idx_t SelectFallback(
    const std::array<VectorRef, sizeof...(ARGS)>& inputs,
    const SelectionVector& sel, idx_t count, SelectionVector* true_sel,
    SelectionVector* false_sel, const InputProfile& profile, ADAPTER& adapter,
    std::index_sequence<Is...> indices) {
    return SelectOutputDispatch<POLICY, ADAPTER, ARGS...>(
      inputs, sel, count, true_sel, false_sel, profile, adapter, indices);
  }

 public:
  template<typename POLICY, typename RESULT_TYPE, typename ADAPTER,
           typename... ARGS>
  static void Execute(const std::array<VectorRef, sizeof...(ARGS)>& inputs,
                      Vector& result, idx_t count, ADAPTER& adapter) {
    ExecuteInternal<POLICY, RESULT_TYPE, ADAPTER, ARGS...>(
      inputs, result, count, adapter, std::index_sequence_for<ARGS...>{});
  }

  template<typename POLICY, typename ADAPTER, typename... ARGS>
  static idx_t Select(const std::array<VectorRef, sizeof...(ARGS)>& inputs,
                      const SelectionVector* sel, idx_t count,
                      SelectionVector* true_sel, SelectionVector* false_sel,
                      ADAPTER& adapter) {
    if (!true_sel && !false_sel) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Either true or false sel must be set"));
    }
    if (!sel) {
      sel = FlatVector::IncrementalSelectionVector();
    }
    auto indices = std::index_sequence_for<ARGS...>{};
    auto profile = GetInputProfile(inputs, indices);
    if constexpr (POLICY::DIRECT_TRUE_FLAT_MASKS != 0) {
      static_assert(sizeof...(ARGS) <= 3,
                    "Direct true-only selection supports up to three inputs");
      if (true_sel && !false_sel) {
        if (profile.all_flat_or_constant &&
            (POLICY::DIRECT_TRUE_FLAT_MASKS &
             (uint64_t(1) << profile.constant_mask))) {
          StaticSelectionSink<true, false> sink(true_sel, false_sel);
          if (profile.any_constant_null) {
            return sink.FillConstant(false, *sel, count);
          }
          return SelectFlatOf<POLICY::DIRECT_TRUE_FLAT_MASKS, decltype(sink),
                              ADAPTER, ARGS...>(
            inputs, *sel, count, profile.constant_mask, sink, adapter, indices);
        }
        return SelectFallback<POLICY, ADAPTER, ARGS...>(
          inputs, *sel, count, true_sel, false_sel, profile, adapter, indices);
      }
    }
    return SelectOutputDispatch<POLICY, ADAPTER, ARGS...>(
      inputs, *sel, count, true_sel, false_sel, profile, adapter, indices);
  }
};

}  // namespace duckdb
