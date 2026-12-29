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

#include "iresearch/common/operator/multiply.hpp"

#include <limits>
#include <utility>

#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// * [multiply]
//===--------------------------------------------------------------------===//
template<>
float MultiplyOperator::Operation(float left, float right) {
  auto result = left * right;
  return result;
}

template<>
double MultiplyOperator::Operation(double left, double right) {
  auto result = left * right;
  return result;
}

namespace {

[[noreturn]] IRS_NO_INLINE void ThrowIntervalOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("interval out of range"));
}

}  // namespace

template<>
interval_t MultiplyOperator::Operation(interval_t left, int64_t right) {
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
    ThrowIntervalOutOfRange();
  }
  return {static_cast<int32_t>(months), static_cast<int32_t>(days), micros};
}

template<>
interval_t MultiplyOperator::Operation(int64_t left, interval_t right) {
  return MultiplyOperator::Operation<interval_t, int64_t, interval_t>(right,
                                                                      left);
}

// TSROUND.
// Avoid std::rint because it can raise exceptions and we know that can't
// happen.
static inline double PGTimestampRound(const double& j) {
  return (std::nearbyint(((double)(j)) * Interval::MICROS_PER_SEC) /
          Interval::MICROS_PER_SEC);
}

// Taken from Postgres src.backend/utils/adt/timestamp.c:interval_mul and
// interval_div
template<typename Scale>
static bool TryScaleInterval(interval_t left, Scale scale, interval_t& result) {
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
  if (!TryCast::Operation<int64_t, double>(left.micros, d)) {
    return false;
  }
  d = std::nearbyint(scale(d) + sec_remainder * Interval::MICROS_PER_SEC);
  if (std::isnan(d) || !TryCast::Operation<double, int64_t>(d, result.micros)) {
    return false;
  }

  return true;
}

template<>
bool TryMultiplyOperator::Operation(interval_t left, double right,
                                    interval_t& result) {
  return TryScaleInterval(
    left, [right](double field) { return field * right; }, result);
}

bool TryDivideInterval(interval_t left, double right, interval_t& result) {
  return TryScaleInterval(
    left, [right](double field) { return field / right; }, result);
}

template<>
interval_t MultiplyOperator::Operation(interval_t left, double right) {
  interval_t result;
  if (!TryMultiplyOperator::Operation(left, right, result)) {
    throw OutOfRangeException("Overflow in multiplication of INTERVAL.");
  }
  return result;
}

template<>
interval_t MultiplyOperator::Operation(double left, interval_t right) {
  return MultiplyOperator::Operation<interval_t, double, interval_t>(right,
                                                                     left);
}

//===--------------------------------------------------------------------===//
// multiply  decimal with overflow check
//===--------------------------------------------------------------------===//
template<typename T, T min, T max>
static bool TryDecimalMultiplyTemplated(T left, T right, T& result) {
  if (!TryMultiplyOperator::Operation(left, right, result) || result < min ||
      result > max) {
    return false;
  }
  return true;
}

template<>
bool TryDecimalMultiply::Operation(int16_t left, int16_t right,
                                   int16_t& result) {
  return TryDecimalMultiplyTemplated<int16_t, -9999, 9999>(left, right, result);
}

template<>
bool TryDecimalMultiply::Operation(int32_t left, int32_t right,
                                   int32_t& result) {
  return TryDecimalMultiplyTemplated<int32_t, -999999999, 999999999>(
    left, right, result);
}

template<>
bool TryDecimalMultiply::Operation(int64_t left, int64_t right,
                                   int64_t& result) {
  return TryDecimalMultiplyTemplated<int64_t, -999999999999999999,
                                     999999999999999999>(left, right, result);
}

template<>
bool TryDecimalMultiply::Operation(hugeint_t left, hugeint_t right,
                                   hugeint_t& result) {
  if (!TryMultiplyOperator::Operation(left, right, result)) {
    return false;
  }
  if (result <= -Hugeint::POWERS_OF_TEN[38] ||
      result >= Hugeint::POWERS_OF_TEN[38]) {
    return false;
  }
  return true;
}

template<>
hugeint_t DecimalMultiplyOverflowCheck::Operation(hugeint_t left,
                                                  hugeint_t right) {
  hugeint_t result;
  if (!TryDecimalMultiply::Operation(left, right, result)) {
    throw OutOfRangeException(
      "Overflow in multiplication of DECIMAL(38) (%s * %s). You might want to "
      "add an "
      "explicit cast to a decimal with a smaller scale.",
      left.ToString(), right.ToString());
  }
  return result;
}

}  // namespace duckdb
