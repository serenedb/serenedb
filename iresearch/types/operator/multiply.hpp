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

#include <cmath>
#include <limits>
#include <utility>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/numeric_cast.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct TryMultiplyOperator {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    static_assert(SAME_INTEGER_TYPE<TA, TB, TR>,
                  "Unimplemented type for TryMultiplyOperator");
    return !__builtin_mul_overflow(left, right, &result);
  }
};

template<>
inline bool TryMultiplyOperator::Operation(hugeint_t left, hugeint_t right,
                                           hugeint_t& result) {
  return Hugeint::TryMultiply(left, right, result);
}

template<>
inline bool TryMultiplyOperator::Operation(uhugeint_t left, uhugeint_t right,
                                           uhugeint_t& result) {
  return Uhugeint::TryMultiply(left, right, result);
}

// TSROUND.
// Avoid std::rint because it can raise exceptions and we know that can't
// happen.
inline double PGTimestampRound(double j) {
  return (std::nearbyint(((double)(j)) * Interval::MICROS_PER_SEC) /
          Interval::MICROS_PER_SEC);
}

// Taken from Postgres src.backend/utils/adt/timestamp.c:interval_mul and
// interval_div
template<typename Scale>
bool TryScaleInterval(interval_t left, Scale scale, interval_t& result) {
  double d = scale(left.months);
  if (std::isnan(d) || d < std::numeric_limits<int32_t>::min() ||
      d > std::numeric_limits<int32_t>::max()) {
    return false;
  }
  result.months = LossyNumericCast<int32_t>(d);

  d = scale(left.days);
  if (std::isnan(d) || d < std::numeric_limits<int32_t>::min() ||
      d > std::numeric_limits<int32_t>::max()) {
    return false;
  }
  result.days = LossyNumericCast<int32_t>(d);

  /*
   * The above correctly handles the whole-number part of the month and day
   * products, but we have to do something with any fractional part
   * resulting when the factor is non-integral.  We cascade the fractions
   * down to lower units using the conversion factors DAYS_PER_MONTH and
   * SECS_PER_DAY.  Note we do NOT cascade up, since we are not forced to do
   * so by the representation.  The user can choose to cascade up later,
   * using justify_hours and/or justify_days.
   */

  /*
   * Fractional months full days into days.
   *
   * Floating point calculation are inherently imprecise, so these
   * calculations are crafted to produce the most reliable result possible.
   * TSROUND() is needed to more accurately produce whole numbers where
   * appropriate.
   */
  double month_remainder =
    (scale(left.months) - result.months) * Interval::DAYS_PER_MONTH;
  month_remainder = PGTimestampRound(month_remainder);
  auto day_remainder = LossyNumericCast<int32_t>(month_remainder);

  double sec_remainder =
    (scale(left.days) - result.days + month_remainder - day_remainder) *
    Interval::SECS_PER_DAY;
  sec_remainder = PGTimestampRound(sec_remainder);

  /*
   * Might have 24:00:00 hours due to rounding, or >24 hours because of time
   * cascade from months and days.  It might still be >24 if the combination
   * of cascade and the seconds factor operation itself.
   */
  if (std::fabs(sec_remainder) >= Interval::SECS_PER_DAY) {
    const auto extra_days =
      LossyNumericCast<int32_t>(sec_remainder / Interval::SECS_PER_DAY);
    if (!TryAddOperator::Operation<int32_t, int32_t, int32_t>(
          result.days, extra_days, result.days)) {
      return false;
    }
    sec_remainder -= extra_days * Interval::SECS_PER_DAY;
  }

  /* cascade units down */
  if (!TryAddOperator::Operation<int32_t, int32_t, int32_t>(
        result.days, day_remainder, result.days)) {
    return false;
  }
  if (!NumericTryCast::Operation(left.micros, d)) {
    return false;
  }
  d = std::nearbyint(scale(d) + sec_remainder * Interval::MICROS_PER_SEC);
  if (std::isnan(d) || !NumericTryCast::Operation(d, result.micros)) {
    return false;
  }

  return true;
}

template<>
inline bool TryMultiplyOperator::Operation(interval_t left, double right,
                                           interval_t& result) {
  return TryScaleInterval(
    left, [right](double field) { return field * right; }, result);
}

inline bool TryDivideInterval(interval_t left, double right,
                              interval_t& result) {
  return TryScaleInterval(
    left, [right](double field) { return field / right; }, result);
}

struct MultiplyOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left * right;
  }
};

template<>
inline interval_t MultiplyOperator::Operation(interval_t left, int64_t right) {
  int64_t months;
  int64_t days;
  int64_t micros;
  if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        left.months, right, months) ||
      !TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(left.days,
                                                                 right, days) ||
      !TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        left.micros, right, micros) ||
      !std::in_range<int32_t>(months) || !std::in_range<int32_t>(days)) {
    Interval::ThrowOutOfRange();
  }
  return {static_cast<int32_t>(months), static_cast<int32_t>(days), micros};
}

template<>
inline interval_t MultiplyOperator::Operation(int64_t left, interval_t right) {
  return MultiplyOperator::Operation<interval_t, int64_t, interval_t>(right,
                                                                      left);
}

template<>
inline interval_t MultiplyOperator::Operation(interval_t left, double right) {
  interval_t result;
  if (!TryMultiplyOperator::Operation(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in multiplication of INTERVAL."));
  }
  return result;
}

template<>
inline interval_t MultiplyOperator::Operation(double left, interval_t right) {
  return MultiplyOperator::Operation<interval_t, double, interval_t>(right,
                                                                     left);
}

struct MultiplyOperatorOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryMultiplyOperator::Operation(left, right, result)) {
      ThrowOverflow(left, right);
    }
    return result;
  }

  template<typename TA, typename TB>
  [[noreturn, gnu::noinline]] static void ThrowOverflow(TA left, TB right) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in multiplication of ",
                            magic_enum::enum_name(GetTypeId<TA>()), " (",
                            NumericHelper::ToString(left), " * ",
                            NumericHelper::ToString(right), ")!"));
  }
};

struct TryDecimalMultiply {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unimplemented type for TryDecimalMultiply"));
  }
};

template<typename T, T min, T max>
bool TryDecimalMultiplyTemplated(T left, T right, T& result) {
  return TryMultiplyOperator::Operation(left, right, result) && result >= min &&
         result <= max;
}

template<>
inline bool TryDecimalMultiply::Operation(int16_t left, int16_t right,
                                          int16_t& result) {
  return TryDecimalMultiplyTemplated<int16_t, -9999, 9999>(left, right, result);
}

template<>
inline bool TryDecimalMultiply::Operation(int32_t left, int32_t right,
                                          int32_t& result) {
  return TryDecimalMultiplyTemplated<int32_t, -999999999, 999999999>(
    left, right, result);
}

template<>
inline bool TryDecimalMultiply::Operation(int64_t left, int64_t right,
                                          int64_t& result) {
  return TryDecimalMultiplyTemplated<int64_t, -999999999999999999,
                                     999999999999999999>(left, right, result);
}

template<>
inline bool TryDecimalMultiply::Operation(hugeint_t left, hugeint_t right,
                                          hugeint_t& result) {
  return TryMultiplyOperator::Operation(left, right, result) &&
         result > -Hugeint::POWERS_OF_TEN[38] &&
         result < Hugeint::POWERS_OF_TEN[38];
}

struct DecimalMultiplyOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryDecimalMultiply::Operation<TA, TB, TR>(left, right, result)) {
      ThrowOverflow(static_cast<int64_t>(left), static_cast<int64_t>(right));
    }
    return result;
  }

  [[noreturn, gnu::cold, gnu::noinline]] static void ThrowOverflow(
    int64_t left, int64_t right);
  [[noreturn, gnu::cold, gnu::noinline]] static void ThrowOverflow(
    hugeint_t left, hugeint_t right);
};

template<>
inline hugeint_t DecimalMultiplyOverflowCheck::Operation(hugeint_t left,
                                                         hugeint_t right) {
  hugeint_t result;
  if (!TryDecimalMultiply::Operation(left, right, result)) {
    ThrowOverflow(left, right);
  }
  return result;
}

}  // namespace duckdb
