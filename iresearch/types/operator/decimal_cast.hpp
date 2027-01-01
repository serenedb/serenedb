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
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compiler.hpp"

namespace duckdb {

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
  result = input ? kPowersOfTen<DST>[scale] : DST{0};
  return true;
}

template<typename SRC, typename DST>
bool StandardNumericToDecimalCast(SRC input, DST& result,
                                  CastParameters& parameters, uint8_t width,
                                  uint8_t scale) {
  // check for overflow
  const auto max_width = kPowersOfTen<int64_t>[width - scale];
  if (std::cmp_greater_equal(input, max_width) ||
      std::cmp_less_equal(input, -max_width)) {
    std::string error = absl::StrCat("Could not cast value ", input,
                                     " to DECIMAL(", width, ",", scale, ")");
    HandleCastError::AssignError(error, parameters,
                                 ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
    return false;
  }
  result = UnsafeNumericCast<DST>(DST(input) * kPowersOfTen<int64_t>[scale]);
  return true;
}

template<typename SRC, typename DST>
bool WideNumericToDecimalCast(SRC input, DST& result,
                              CastParameters& parameters, uint8_t width,
                              uint8_t scale) {
  // check for overflow
  const auto max_width = kPowersOfTen<SRC>[width - scale];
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
  using Convert =
    std::conditional_t<std::is_same_v<SRC, hugeint_t>, Hugeint, Uhugeint>;
  result = Convert::template Cast<DST>(input * kPowersOfTen<SRC>[scale]);
  return true;
}

template<typename SRC, typename DST>
bool DoubleToDecimalCast(SRC input, DST& result, CastParameters& parameters,
                         uint8_t width, uint8_t scale) {
  double value = input * kPowersOfTen<double>[scale];
  double roundedValue = round(value);
  if (roundedValue <= -kPowersOfTen<double>[width] ||
      roundedValue >= kPowersOfTen<double>[width] ||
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
    } else if constexpr (std::is_same_v<SRC, string_t>) {
      if (Batch(&input, 1, &result, width, scale)) {
        return true;
      }
      HandleCastError::AssignStringToDecimalError(input, width, scale, '.',
                                                  parameters);
      return false;
    } else if constexpr (std::is_floating_point_v<SRC>) {
      return DoubleToDecimalCast(input, result, parameters, width, scale);
    } else if constexpr (!TypeIsNumber<SRC>()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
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
    return irs::casts::ScaleRows(input, count, kPowersOfTen<double>[scale],
                                 kPowersOfTen<double>[width], result);
  }

  template<typename DST>
  static bool Batch(const string_t* input, idx_t count, DST* result,
                    uint8_t width, uint8_t scale);
};

//===--------------------------------------------------------------------===//
// Decimal -> Numeric Cast
//===--------------------------------------------------------------------===//
template<typename SRC, typename DST>
bool TryCastDecimalToNumeric(SRC input, DST& result, CastParameters& parameters,
                             uint8_t scale) {
  // Round away from 0.
  using Wide =
    std::conditional_t<std::is_same_v<SRC, hugeint_t>, hugeint_t, int64_t>;
  const auto half = kHalfPowersOfTen<Wide>[scale];
  const auto scaled_value =
    (input < 0 ? input - half : input + half) / kPowersOfTen<Wide>[scale];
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

template<typename DST>
IRS_NO_INLINE DST RoundDecimal(int64_t input, uint8_t scale) {
  return fast_float::integer_times_pow10<DST>(input, -scale);
}

template<typename DST>
IRS_NO_INLINE DST RoundDecimal(hugeint_t input, uint8_t scale) {
  const auto magnitude = NumberText::Magnitude(input);
  if (magnitude.upper == 0) {
    const auto result =
      fast_float::integer_times_pow10<DST>(magnitude.lower, -scale);
    return input < 0 ? -result : result;
  }
  char buffer[NumberText::SLACK];
  const auto* const end = NumberText::WriteDecimal(input, scale, buffer);
  DST result;
  fast_float::from_chars(buffer, end, result);
  return result;
}

template<typename SRC, typename DST>
DST CastDecimalToFloatingPoint(SRC input, uint8_t scale) {
  if (scale == 0 ||
      CanUseDecimalFloatingPointFastPath<SRC, DST>(input, scale)) {
    // Fast path, integer and decimal exponent are representable exactly as a
    // float/double
    return Cast::Operation<SRC, DST>(input) / DST(kPowersOfTen<double>[scale]);
  }
  return RoundDecimal<DST>(input, scale);
}

struct TryCastFromDecimal {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, CastParameters& parameters,
                        uint8_t width, uint8_t scale) {
    if constexpr (std::is_same_v<DST, bool>) {
      return TryCast::Operation(input, result);
    } else if constexpr (std::is_floating_point_v<DST>) {
      result = CastDecimalToFloatingPoint<SRC, DST>(input, scale);
      return true;
    } else if constexpr (!TypeIsNumber<DST>()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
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
             irs::casts::DivideRows(input, count,
                                    DST(kPowersOfTen<double>[scale]), result);
    } else {
      const auto divisor = kPowersOfTen<int64_t>[scale];
      return irs::casts::DivideRows(
        input, count, divisor, irs::casts::QuotientLimit<DST>(divisor), result);
    }
  }
};

}  // namespace duckdb
