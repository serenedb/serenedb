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

#include <absl/strings/str_format.h>

#include <cmath>
#include <limits>

#include "fast_float/fast_float.h"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

enum class ExponentType : uint8_t {
  NONE,
  POSITIVE,
  NEGATIVE,
};

template<typename T>
struct DecimalCastTraits {
  using POWERS_OF_TEN_CLASS = NumericHelper;
};

template<>
struct DecimalCastTraits<hugeint_t> {
  using POWERS_OF_TEN_CLASS = Hugeint;
};

template<>
struct DecimalCastTraits<uhugeint_t> {
  using POWERS_OF_TEN_CLASS = Uhugeint;
};

//===--------------------------------------------------------------------===//
// Numeric -> Decimal Cast
//===--------------------------------------------------------------------===//
template<typename DST>
bool TryCastBoolToDecimal(bool input, DST& result, CastParameters& parameters,
                          uint8_t width, uint8_t scale) {
  if (input && width <= scale) {
    HandleCastError::AssignError(
      absl::StrCat("Could not cast value true to DECIMAL(", width, ",", scale,
                   ")"),
      parameters, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
  result = UnsafeNumericCast<DST>(
    input ? DecimalCastTraits<DST>::POWERS_OF_TEN_CLASS::POWERS_OF_TEN[scale]
          : 0);
  return true;
}

template<typename SRC, typename DST>
bool StandardNumericToDecimalCast(SRC input, DST& result,
                                  CastParameters& parameters, uint8_t width,
                                  uint8_t scale) {
  // check for overflow
  const auto max_width = NumericHelper::POWERS_OF_TEN[width - scale];
  if (std::cmp_greater_equal(input, max_width) ||
      std::cmp_less_equal(input, -max_width)) {
    std::string error = absl::StrCat("Could not cast value ", input,
                                     " to DECIMAL(", width, ",", scale, ")");
    HandleCastError::AssignError(error, parameters,
                                 ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
  result =
    UnsafeNumericCast<DST>(DST(input) * NumericHelper::POWERS_OF_TEN[scale]);
  return true;
}

template<typename SRC, typename DST>
bool WideNumericToDecimalCast(SRC input, DST& result,
                              CastParameters& parameters, uint8_t width,
                              uint8_t scale) {
  using POWERS = typename DecimalCastTraits<SRC>::POWERS_OF_TEN_CLASS;
  // check for overflow
  const auto max_width = POWERS::POWERS_OF_TEN[width - scale];
  bool overflows = input >= max_width;
  if constexpr (std::is_same_v<SRC, hugeint_t>) {
    overflows = overflows || input <= -max_width;
  }
  if (overflows) {
    std::string error = absl::StrCat("Could not cast value ", input.ToString(),
                                     " to DECIMAL(", width, ",", scale, ")");
    HandleCastError::AssignError(error, parameters,
                                 ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
  result = POWERS::template Cast<DST>(input * POWERS::POWERS_OF_TEN[scale]);
  return true;
}

template<typename SRC, typename DST>
bool DoubleToDecimalCast(SRC input, DST& result, CastParameters& parameters,
                         uint8_t width, uint8_t scale) {
  double value = input * NumericHelper::DOUBLE_POWERS_OF_TEN[scale];
  double roundedValue = round(value);
  if (roundedValue <= -NumericHelper::DOUBLE_POWERS_OF_TEN[width] ||
      roundedValue >= NumericHelper::DOUBLE_POWERS_OF_TEN[width] ||
      !Value::IsFinite(roundedValue)) {
    std::string error = absl::StrFormat(
      "Could not cast value %f to DECIMAL(%d,%d)", input, width, scale);
    HandleCastError::AssignError(error, parameters,
                                 Value::IsNan(input)
                                   ? ERRCODE_FEATURE_NOT_SUPPORTED
                                   : ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
  // For some reason PG does not use statistical rounding here (even though it
  // _does_ for integers...)
  result = Cast::Operation<double, DST>(roundedValue);
  return true;
}

struct TryCastToDecimal {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, CastParameters& parameters,
                        uint8_t width, uint8_t scale) {
    if constexpr (std::is_same_v<SRC, bool>) {
      return TryCastBoolToDecimal(input, result, parameters, width, scale);
    } else if constexpr (std::is_floating_point_v<SRC>) {
      return DoubleToDecimalCast(input, result, parameters, width, scale);
    } else if constexpr (!TypeIsNumber<SRC>()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented type for TryCastToDecimal!"));
    } else if constexpr (!std::is_integral_v<SRC>) {
      return WideNumericToDecimalCast(input, result, parameters, width, scale);
    } else if constexpr (std::is_same_v<DST, hugeint_t>) {
      return WideNumericToDecimalCast(Hugeint::Convert(input), result,
                                      parameters, width, scale);
    } else {
      return StandardNumericToDecimalCast(input, result, parameters, width,
                                          scale);
    }
  }

  template<std::floating_point SRC, irs::casts::Integer DST>
  static bool Batch(const SRC* input, idx_t count, DST* result, uint8_t width,
                    uint8_t scale) {
    return irs::casts::ScaleRows(
      input, count, NumericHelper::DOUBLE_POWERS_OF_TEN[scale],
      NumericHelper::DOUBLE_POWERS_OF_TEN[width], result);
  }

  template<typename DST>
  static bool Batch(const string_t* input, idx_t count, DST* result,
                    uint8_t width, uint8_t scale);
};

struct TryCastToDecimalCommaSeparated {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters, uint8_t width,
                               uint8_t scale) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Unimplemented type for TryCastToDecimal!"));
  }
};

//===--------------------------------------------------------------------===//
// Decimal -> Numeric Cast
//===--------------------------------------------------------------------===//
template<typename SRC, typename DST>
bool TryCastDecimalToNumeric(SRC input, DST& result, CastParameters& parameters,
                             uint8_t scale) {
  // Round away from 0.
  const auto power =
    DecimalCastTraits<SRC>::POWERS_OF_TEN_CLASS::POWERS_OF_TEN[scale];
  const auto rounding = (input < 0 ? -power : power) / 2;
  const auto scaled_value = (input + rounding) / power;
  if (!TryCast::Operation<SRC, DST>(static_cast<SRC>(scaled_value), result)) {
    std::string error = absl::StrCat(
      "Failed to cast decimal value ", ConvertToString::Operation(scaled_value),
      " to type ", magic_enum::enum_name(GetTypeId<DST>()));
    HandleCastError::AssignError(error, parameters,
                                 ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
  return true;
}

template<typename SRC, typename DST>
bool CanUseDecimalFloatingPointFastPath(SRC input, uint8_t scale) {
  constexpr auto MAX_REPRESENTABLE_EXACTLY =
    int64_t(1) << std::numeric_limits<DST>::digits;
  return fast_float::binary_format<DST>::min_exponent_fast_path() <= -scale &&
         -scale <= fast_float::binary_format<DST>::max_exponent_fast_path() &&
         input <= MAX_REPRESENTABLE_EXACTLY &&
         input >= -MAX_REPRESENTABLE_EXACTLY;
}

template<typename SRC, typename DST>
bool TryCastDecimalToFloatingPoint(SRC input, DST& result, uint8_t width,
                                   uint8_t scale) {
  if (scale == 0 ||
      CanUseDecimalFloatingPointFastPath<SRC, DST>(input, scale)) {
    // Fast path, integer and decimal exponent are representable exactly as a
    // float/double
    result = Cast::Operation<SRC, DST>(input) /
             DST(NumericHelper::DOUBLE_POWERS_OF_TEN[scale]);
    return true;
  }
  char decimal_buffer[DecimalWidth<hugeint_t>::max + 3];
  auto len = DecimalToString::DecimalLength<SRC>(input, width, scale);
  D_ASSERT(len <= static_cast<int>(sizeof(decimal_buffer)));
  DecimalToString::FormatDecimal<SRC>(input, width, scale, decimal_buffer,
                                      UnsafeNumericCast<idx_t>(len));
  auto parse_result = fast_float::from_chars(
    decimal_buffer, decimal_buffer + UnsafeNumericCast<idx_t>(len), result);
  return parse_result.ec == std::errc();
}

struct TryCastFromDecimal {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, CastParameters& parameters,
                        uint8_t width, uint8_t scale) {
    if constexpr (std::is_same_v<DST, bool>) {
      return TryCast::Operation(input, result);
    } else if constexpr (std::is_floating_point_v<DST>) {
      return TryCastDecimalToFloatingPoint(input, result, width, scale);
    } else if constexpr (!TypeIsNumber<DST>()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented type for TryCastFromDecimal!"));
    } else {
      return TryCastDecimalToNumeric(input, result, parameters, scale);
    }
  }

  template<irs::casts::Integer SRC, irs::casts::Number DST>
  static bool Batch(const SRC* input, idx_t count, DST* result, uint8_t,
                    uint8_t scale) {
    if constexpr (std::is_floating_point_v<DST>) {
      return CanUseDecimalFloatingPointFastPath<SRC, DST>(0, scale) &&
             irs::casts::DivideRows(
               input, count, DST(NumericHelper::DOUBLE_POWERS_OF_TEN[scale]),
               result);
    } else {
      const auto divisor = NumericHelper::POWERS_OF_TEN[scale];
      return irs::casts::DivideRows(
        input, count, divisor, irs::casts::QuotientLimit<DST>(divisor), result);
    }
  }
};

//===--------------------------------------------------------------------===//
// Cast Decimal <-> VARCHAR
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(string_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(string_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(string_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(string_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int16_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int32_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int64_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input,
                                               hugeint_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);

struct StringCastFromDecimal {
  template<typename SRC>
  static inline string_t Operation(SRC input, uint8_t width, uint8_t scale,
                                   StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Unimplemented type for string cast!"));
  }
};

template<>
string_t StringCastFromDecimal::Operation(int16_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);
template<>
string_t StringCastFromDecimal::Operation(int32_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);
template<>
string_t StringCastFromDecimal::Operation(int64_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);
template<>
string_t StringCastFromDecimal::Operation(hugeint_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);

}  // namespace duckdb
