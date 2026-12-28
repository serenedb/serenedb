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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <span>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/nested_to_varchar.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/general_cast.hpp"
#include "iresearch/vector/selection.hpp"

namespace duckdb {

template<typename OP>
struct VectorStringCastOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               StringHeap& heap) {
    return OP::template Operation<INPUT_TYPE>(input, heap);
  }
};

template<typename RESULT_TYPE, typename INPUT_TYPE>
[[gnu::noinline]] RESULT_TYPE VectorTryCastFailure(INPUT_TYPE input,
                                                   ValidityMask& mask,
                                                   idx_t idx,
                                                   VectorTryCastData& data) {
  return HandleVectorCastError::Operation<RESULT_TYPE>(
    HandleVectorCastError::NeedsMessage(data)
      ? CastExceptionText<INPUT_TYPE, RESULT_TYPE>(input)
      : std::string(),
    mask, idx, data);
}

template<typename RESULT_TYPE, typename INPUT_TYPE>
[[gnu::noinline]] RESULT_TYPE VectorTryCastStringFailure(
  INPUT_TYPE input, ValidityMask& mask, idx_t idx, VectorTryCastData& data) {
  return HandleVectorCastError::Operation<RESULT_TYPE>(
    HandleVectorCastError::NeedsMessage(data)
      ? CastExceptionText<INPUT_TYPE>(input, data.result.GetType())
      : std::string(),
    mask, idx, data);
}

template<typename OP>
struct VectorTryCastOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, ValidityMask& mask,
                               idx_t idx, VectorTryCastData& data) {
    RESULT_TYPE output;
    if (OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input, output))
      [[likely]] {
      return output;
    }
    return VectorTryCastFailure<RESULT_TYPE>(input, mask, idx, data);
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    VectorTryCastData&)
    requires requires { OP::Batch(input, count, result); }
  {
    return OP::Batch(input, count, result);
  }
};

template<typename OP>
struct VectorTryCastStrictOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               VectorTryCastData& data) {
    RESULT_TYPE output;
    if (OP::template Operation<INPUT_TYPE, RESULT_TYPE>(
          input, output, data.parameters.strict)) [[likely]] {
      return output;
    }
    return VectorTryCastFailure<RESULT_TYPE>(input, mask, idx, data);
  }
};

template<typename OP>
struct VectorTryCastErrorOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               VectorTryCastData& data) {
    RESULT_TYPE output;
    if (OP::template Operation<INPUT_TYPE, RESULT_TYPE>(
          input, output, data.parameters)) [[likely]] {
      return output;
    }
    return VectorTryCastFailure<RESULT_TYPE>(input, mask, idx, data);
  }
};

template<typename OP>
struct VectorTryCastStringOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               VectorTryCastData& data) {
    RESULT_TYPE output;
    if (OP::template Operation<INPUT_TYPE, RESULT_TYPE>(
          input, output, data.result, data.parameters)) [[likely]] {
      return output;
    }
    return VectorTryCastStringFailure<RESULT_TYPE>(input, mask, idx, data);
  }
};

struct VectorDecimalCastData {
  VectorDecimalCastData(Vector& result, CastParameters& parameters,
                        uint8_t width_p, uint8_t scale_p)
    : vector_cast_data(result, parameters), width(width_p), scale(scale_p) {}

  VectorTryCastData vector_cast_data;
  uint8_t width;
  uint8_t scale;
};

template<typename OP>
struct VectorDecimalCastOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               VectorDecimalCastData& data) {
    RESULT_TYPE result_value;
    if (!OP::template Operation<INPUT_TYPE, RESULT_TYPE>(
          input, result_value, data.vector_cast_data.parameters, data.width,
          data.scale)) {
      return HandleVectorCastError::Operation<RESULT_TYPE>(
        "Failed to cast decimal value", mask, idx, data.vector_cast_data);
    }
    return result_value;
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    VectorDecimalCastData& data)
    requires requires {
      OP::Batch(input, count, result, data.width, data.scale);
    }
  {
    return OP::Batch(input, count, result, data.width, data.scale);
  }
};

template<typename NATIVE>
struct IntegerToDecimalData {
  IntegerToDecimalData(Vector& result, CastParameters& parameters,
                       uint8_t width, uint8_t scale)
    : cast_data(result, parameters, width, scale),
      limit(PowerOfTen(width - scale)),
      factor(PowerOfTen(scale)) {}

  static NATIVE PowerOfTen(idx_t exponent) {
    if constexpr (std::is_same_v<NATIVE, int64_t>) {
      return NumericHelper::POWERS_OF_TEN[exponent];
    } else {
      return Hugeint::POWERS_OF_TEN[exponent].ToInt128();
    }
  }

  VectorDecimalCastData cast_data;
  NATIVE limit;
  NATIVE factor;
};

template<typename RESULT_TYPE, typename INPUT_TYPE>
[[gnu::noinline]] RESULT_TYPE ToDecimalFailure(INPUT_TYPE input,
                                               ValidityMask& mask, idx_t idx,
                                               VectorDecimalCastData& data) {
  if (HandleVectorCastError::NeedsMessage(data.vector_cast_data)) {
    return VectorDecimalCastOperator<TryCastToDecimal>::Operation<INPUT_TYPE,
                                                                  RESULT_TYPE>(
      input, mask, idx, data);
  }
  return HandleVectorCastError::Operation<RESULT_TYPE>(std::string(), mask, idx,
                                                       data.vector_cast_data);
}

struct IntegerToDecimalOperator {
  template<typename RESULT_TYPE>
  using Native =
    typename std::conditional<std::is_same_v<RESULT_TYPE, hugeint_t>,
                              absl::int128, int64_t>::type;

  template<typename INPUT_TYPE, typename NATIVE>
  static bool Fits(INPUT_TYPE input, NATIVE limit) {
    if constexpr (std::is_same_v<NATIVE, int64_t> &&
                  std::is_unsigned_v<INPUT_TYPE>) {
      return uint64_t(input) < uint64_t(limit);
    } else {
      return NATIVE(input) < limit && NATIVE(input) > -limit;
    }
  }

  template<typename RESULT_TYPE, typename INPUT_TYPE>
  static RESULT_TYPE Scale(INPUT_TYPE input, Native<RESULT_TYPE> factor) {
    if constexpr (std::is_same_v<RESULT_TYPE, hugeint_t>) {
      return hugeint_t::FromInt128(absl::int128(input) * factor);
    } else {
      return static_cast<RESULT_TYPE>(static_cast<int64_t>(input) * factor);
    }
  }

  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(
    INPUT_TYPE input, ValidityMask& mask, idx_t idx,
    IntegerToDecimalData<Native<RESULT_TYPE>>& data) {
    if (Fits(input, data.limit)) [[likely]] {
      return Scale<RESULT_TYPE>(input, data.factor);
    }
    return ToDecimalFailure<RESULT_TYPE>(input, mask, idx, data.cast_data);
  }
};

struct TextToDecimalOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input, ValidityMask& mask, idx_t idx,
                               VectorDecimalCastData& data) {
    RESULT_TYPE result;
    if (Batch(&input, 1, &result, data)) [[likely]] {
      return result;
    }
    return ToDecimalFailure<RESULT_TYPE>(input, mask, idx, data);
  }

  template<typename RESULT_TYPE>
  static bool Batch(const string_t* input, idx_t count, RESULT_TYPE* result,
                    VectorDecimalCastData& data) {
    return TryCastToDecimal::Batch(input, count, result, data.width,
                                   data.scale);
  }

  template<typename INPUT_TYPE, irs::casts::Integer RESULT_TYPE>
  static bool Batch(const INPUT_TYPE* input, idx_t count, RESULT_TYPE* result,
                    IntegerToDecimalData<int64_t>& data) {
    return irs::casts::ScaleRows(input, count, data.factor, data.limit, result);
  }
};

struct VectorCastHelpers {
  template<typename SRC, typename DST, typename OP>
  static bool TemplatedCastLoop(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
    UnaryExecutor::Execute<SRC, DST, OP>(source, result, count);
    return true;
  }

  template<typename SRC, typename DST, typename OP>
  static bool TemplatedTryCastLoop(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters) {
    VectorTryCastData input(result, parameters);
    UnaryExecutor::GenericExecute<SRC, DST, OP>(source, result, count, input,
                                                parameters.error_message);
    return input.all_converted;
  }

  template<typename SRC, typename DST, typename OP>
  static bool TryCastLoop(Vector& source, Vector& result, idx_t count,
                          CastParameters& parameters) {
    return TemplatedTryCastLoop<SRC, DST, VectorTryCastOperator<OP>>(
      source, result, count, parameters);
  }

  template<typename SRC, typename DST, typename OP>
  static bool TryCastStrictLoop(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
    return TemplatedTryCastLoop<SRC, DST, VectorTryCastStrictOperator<OP>>(
      source, result, count, parameters);
  }

  template<typename SRC, typename DST, typename OP>
  static bool TryCastErrorLoop(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
    return TemplatedTryCastLoop<SRC, DST, VectorTryCastErrorOperator<OP>>(
      source, result, count, parameters);
  }

  template<typename SRC, typename DST, typename OP>
  static bool TryCastStringLoop(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
    return TemplatedTryCastLoop<SRC, DST, VectorTryCastStringOperator<OP>>(
      source, result, count, parameters);
  }

  template<typename SRC, typename OP, typename RES = string_t>
  static bool StringCast(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
    D_ASSERT(result.GetType().InternalType() == PhysicalType::VARCHAR);
    auto& heap = StringVector::GetStringHeap(result);
    UnaryExecutor::GenericExecute<SRC, RES, VectorStringCastOperator<OP>>(
      source, result, count, heap);
    return true;
  }

  template<typename SRC, typename T, typename OP>
  static bool TemplatedDecimalCast(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale) {
    VectorDecimalCastData input(result, parameters, width, scale);
    UnaryExecutor::GenericExecute<SRC, T, VectorDecimalCastOperator<OP>>(
      source, result, count, input, parameters.error_message);
    return input.vector_cast_data.all_converted;
  }

  template<typename SRC, typename T, typename OP>
  static bool NumericToDecimalCast(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale) {
    if constexpr (std::is_integral_v<SRC> && !std::is_same_v<SRC, bool>) {
      IntegerToDecimalData<IntegerToDecimalOperator::Native<T>> input(
        result, parameters, width, scale);
      if constexpr (sizeof(SRC) < sizeof(T)) {
        if (IntegerToDecimalOperator::Fits(NumericLimits<SRC>::Minimum(),
                                           input.limit) &&
            IntegerToDecimalOperator::Fits(NumericLimits<SRC>::Maximum(),
                                           input.limit)) {
          UnaryExecutor::Execute<SRC, T>(
            source, result, count, [factor = input.factor](SRC value) {
              return IntegerToDecimalOperator::Scale<T>(value, factor);
            });
          return true;
        }
      }
      UnaryExecutor::GenericExecute<SRC, T, IntegerToDecimalOperator>(
        source, result, count, input, parameters.error_message);
      return input.cast_data.vector_cast_data.all_converted;
    } else if constexpr (std::is_same_v<SRC, string_t>) {
      VectorDecimalCastData input(result, parameters, width, scale);
      UnaryExecutor::GenericExecute<SRC, T, TextToDecimalOperator>(
        source, result, count, input, parameters.error_message);
      return input.vector_cast_data.all_converted;
    } else {
      return TemplatedDecimalCast<SRC, T, OP>(source, result, count, parameters,
                                              width, scale);
    }
  }

  template<typename T, typename OP = TryCastToDecimal>
  static bool ToDecimalCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
    auto& result_type = result.GetType();
    auto width = DecimalType::GetWidth(result_type);
    auto scale = DecimalType::GetScale(result_type);
    switch (result_type.InternalType()) {
      case PhysicalType::INT16:
        return NumericToDecimalCast<T, int16_t, OP>(source, result, count,
                                                    parameters, width, scale);
      case PhysicalType::INT32:
        return NumericToDecimalCast<T, int32_t, OP>(source, result, count,
                                                    parameters, width, scale);
      case PhysicalType::INT64:
        return NumericToDecimalCast<T, int64_t, OP>(source, result, count,
                                                    parameters, width, scale);
      case PhysicalType::INT128:
        return NumericToDecimalCast<T, hugeint_t, OP>(source, result, count,
                                                      parameters, width, scale);
      default:
        throw InternalException("Unimplemented internal type for decimal");
    }
  }

  template<typename IsPresent>
  static bool CastPresentRows(const BoundCastInfo& cast, Vector& source,
                              Vector& result, idx_t count,
                              CastParameters& parameters,
                              const IsPresent& is_present) {
    if (!cast.checks_domain) {
      return cast.Cast(source, result, count, parameters);
    }
    idx_t present = 0;
    while (present < count && is_present(present)) {
      ++present;
    }
    if (present == count) {
      return cast.Cast(source, result, count, parameters);
    }
    SelectionVector rows(count);
    SelectionVector positions(count);
    SelectionVector absent(count);
    idx_t missing = 0;
    present = 0;
    for (idx_t row = 0; row < count; ++row) {
      const bool keep = is_present(row);
      positions.set_index(row, keep ? present : 0);
      rows.AppendIf(present, row, keep);
      absent.AppendIf(missing, row, !keep);
    }
    if (present == 0) {
      ConstantVector::SetNull(result, count_t(count));
      result.Flatten();
      return true;
    }
    Vector input(source, rows, present);
    Vector output(result.GetType(), present);
    const bool converted = cast.Cast(input, output, present, parameters);
    result.Slice(output, positions, count);
    result.Flatten();
    for (idx_t i = 0; i < missing; ++i) {
      FlatVector::SetNull(result, absent.get_index(i), true);
    }
    return converted;
  }

  template<bool STRUCT_KEY>
  static idx_t CalculateEscapedStringLength(const string_t& string,
                                            bool& needs_quotes) {
    auto base_length = string.GetSize();
    auto string_data = string.GetData();
    needs_quotes = false;

    if (base_length == 0) {
      //! Empty quotes
      needs_quotes = true;
      return 2;
    }

    if (STRUCT_KEY) {
      needs_quotes = true;
    } else if (absl::ascii_isspace(string_data[0])) {
      needs_quotes = true;
    } else if (base_length >= 2 &&
               absl::ascii_isspace(string_data[base_length - 1])) {
      needs_quotes = true;
    } else if (absl::EqualsIgnoreCase(
                 std::string_view(string_data, base_length), "null")) {
      needs_quotes = true;
    } else {
      needs_quotes = NestedToVarcharCast::QUOTE_BYTES.In(string.AsView());
    }

    if (!needs_quotes) {
      return base_length;
    }
    return QuotedLength(string.AsView());
  }

  static idx_t QuotedLength(std::string_view text) {
    return text.size() + CountSpecials(text, MatchAny('\'', '\\')) + 2;
  }

  static idx_t CalculateStringLength(const string_t& string,
                                     bool& needs_quotes) {
    needs_quotes = false;
    return string.GetSize();
  }

  static idx_t CalculateOwnTextLength(const string_t& string,
                                      bool& needs_quotes) {
    const auto base_length = string.GetSize();
    const auto string_data = string.GetData();
    needs_quotes = base_length == 0 || absl::ascii_isspace(string_data[0]) ||
                   absl::ascii_isspace(string_data[base_length - 1]) ||
                   absl::EqualsIgnoreCase(
                     std::string_view(string_data, base_length), "null");
    needs_quotes = needs_quotes || NestedToVarcharCast::OWN_TEXT_QUOTE_BYTES.In(
                                     string.AsView());
    if (!needs_quotes) {
      return base_length;
    }
    return QuotedLength(string.AsView());
  }

  static NestedChildText BindChildText(BindCastInput& input,
                                       const LogicalType& type);

  template<bool STRUCT_KEY>
  static idx_t WriteEscapedString(void* dest, const string_t& string,
                                  bool needs_quotes) {
    auto base_length = string.GetSize();
    if (base_length == 0) {
      D_ASSERT(needs_quotes);
      memcpy(dest, "''", 2);
      return 2;
    }

    auto destination = reinterpret_cast<char*>(dest);
    if (!needs_quotes) {
      memcpy(destination, string.GetData(), base_length);
      return base_length;
    }

    *destination = '\'';
    char* end = WritePrefixed(destination + 1, string.AsView(),
                              MatchAny('\'', '\\'), '\\');
    *end++ = '\'';
    return NumericCast<idx_t>(end - destination);
  }

  static idx_t WriteString(void* dest, const string_t& string,
                           bool needs_quotes) {
    D_ASSERT(needs_quotes == false);
    auto len = string.GetSize();
    memcpy(dest, string.GetData(), len);
    return len;
  }
};

struct VectorStringToList {
  static bool SplitStringList(const string_t& input, idx_t& child_end,
                              Vector& child, const CastParameters& parameters);
  static bool SplitStringList(const string_t& input, char array_delimiter,
                              idx_t& child_end, Vector& child,
                              const CastParameters& parameters);
  static bool StringToNestedTypeCastLoop(
    const Vector& source, const string_t* source_data,
    ValidityMask& source_mask, Vector& result, ValidityMask& result_mask,
    idx_t count, CastParameters& parameters, const SelectionVector* sel);
};

struct VectorStringToArray {
  static bool SplitStringArray(const string_t& input, idx_t child_begin,
                               idx_t array_size, idx_t& elements, Vector& child,
                               const CastParameters& parameters);
  static bool StringToNestedTypeCastLoop(
    const Vector& source, const string_t* source_data,
    ValidityMask& source_mask, Vector& result, ValidityMask& result_mask,
    idx_t count, CastParameters& parameters, const SelectionVector* sel);
};

struct VectorStringToStruct {
  static bool SplitStruct(
    const string_t& input, std::span<Vector> varchar_vectors, idx_t& row_idx,
    string_map_t<idx_t>& child_names, Vector& key_strings,
    std::span<const std::reference_wrapper<ValidityMask>> child_masks);
  static bool StringToNestedTypeCastLoop(
    const Vector& source, const string_t* source_data,
    ValidityMask& source_mask, Vector& result, ValidityMask& result_mask,
    idx_t count, CastParameters& parameters, const SelectionVector* sel);
};

struct VectorStringToMap {
  static bool SplitStringMap(const string_t& input, idx_t& child_end,
                             Vector& varchar_key, Vector& varchar_val,
                             const CastParameters& parameters);
  static bool StringToNestedTypeCastLoop(
    const Vector& source, const string_t* source_data,
    ValidityMask& source_mask, Vector& result, ValidityMask& result_mask,
    idx_t count, CastParameters& parameters, const SelectionVector* sel);
};

}  // namespace duckdb
