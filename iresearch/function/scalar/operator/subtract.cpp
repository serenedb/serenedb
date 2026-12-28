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

#include "iresearch/common/operator/subtract.hpp"

#include <limits>

#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// - [subtract]
//===--------------------------------------------------------------------===//
template<>
float SubtractOperator::Operation(float left, float right) {
  auto result = left - right;
  return result;
}

template<>
double SubtractOperator::Operation(double left, double right) {
  auto result = left - right;
  return result;
}

template<>
int64_t SubtractOperator::Operation(date_t left, date_t right) {
  if (!left.IsFinite() || !right.IsFinite()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("cannot subtract infinite dates"));
  }
  return int64_t(left.days) - int64_t(right.days);
}

template<>
date_t SubtractOperator::Operation(date_t left, int32_t right) {
  if (!left.IsFinite()) {
    return left;
  }
  int32_t days;
  if (!TrySubtractOperator::Operation(left.days, right, days)) {
    throw OutOfRangeException("Date out of range");
  }

  date_t result(days);
  if (!result.IsFinite()) {
    throw OutOfRangeException("Date out of range");
  }
  return result;
}

template<>
interval_t SubtractOperator::Operation(interval_t left, interval_t right) {
  interval_t result;
  if (!TrySubtractOperator::Operation(left.months, right.months,
                                      result.months)) {
    throw OutOfRangeException("Interval months subtraction out of range");
  }
  if (!TrySubtractOperator::Operation(left.days, right.days, result.days)) {
    throw OutOfRangeException("Interval days subtraction out of range");
  }
  if (!TrySubtractOperator::Operation(left.micros, right.micros,
                                      result.micros)) {
    throw OutOfRangeException("Interval micros subtraction out of range");
  }
  return result;
}

template<>
timestamp_t SubtractOperator::Operation(date_t left, interval_t right) {
  return AddOperator::Operation<date_t, interval_t, timestamp_t>(
    left, Interval::Invert(right));
}

template<>
timestamp_t SubtractOperator::Operation(timestamp_t left, interval_t right) {
  return AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(
    left, Interval::Invert(right));
}

template<>
interval_t SubtractOperator::Operation(dtime_t left, dtime_t right) {
  return {0, 0, left.value - right.value};
}

template<>
interval_t SubtractOperator::Operation(timestamp_t left, timestamp_t right) {
  return Interval::GetDifference(left, right);
}

template<>
int64_t SubtractOperator::Operation(timestamp_t left, timestamp_t right) {
  int64_t result;
  if (!TrySubtractOperator::Operation(left, right, result)) {
    throw OutOfRangeException("Overflow in timestamp subtraction");
  }
  return result;
}

//===--------------------------------------------------------------------===//
// subtract decimal with overflow check
//===--------------------------------------------------------------------===//
template<typename T, T min, T max>
static bool TryDecimalSubtractTemplated(T left, T right, T& result) {
  if (right < 0) {
    if (max + right < left) {
      return false;
    }
  } else {
    if (min + right > left) {
      return false;
    }
  }
  result = left - right;
  return true;
}

template<>
bool TryDecimalSubtract::Operation(int16_t left, int16_t right,
                                   int16_t& result) {
  return TryDecimalSubtractTemplated<int16_t, -9999, 9999>(left, right, result);
}

template<>
bool TryDecimalSubtract::Operation(int32_t left, int32_t right,
                                   int32_t& result) {
  return TryDecimalSubtractTemplated<int32_t, -999999999, 999999999>(
    left, right, result);
}

template<>
bool TryDecimalSubtract::Operation(int64_t left, int64_t right,
                                   int64_t& result) {
  return TryDecimalSubtractTemplated<int64_t, -999999999999999999,
                                     999999999999999999>(left, right, result);
}

template<>
bool TryDecimalSubtract::Operation(hugeint_t left, hugeint_t right,
                                   hugeint_t& result) {
  if (!TrySubtractOperator::Operation(left, right, result)) {
    return false;
  }
  if (result <= -Hugeint::POWERS_OF_TEN[38] ||
      result >= Hugeint::POWERS_OF_TEN[38]) {
    return false;
  }
  return true;
}

template<>
hugeint_t DecimalSubtractOverflowCheck::Operation(hugeint_t left,
                                                  hugeint_t right) {
  hugeint_t result;
  if (!TryDecimalSubtract::Operation(left, right, result)) {
    throw OutOfRangeException("Overflow in subtract of DECIMAL(38) (%s - %s);",
                              left.ToString(), right.ToString());
  }
  return result;
}

//===--------------------------------------------------------------------===//
// subtract time operator
//===--------------------------------------------------------------------===//
[[noreturn, gnu::noinline]] static void ThrowIntervalMicrosRange() {
  throw OutOfRangeException("Interval micros value out of range");
}

template<>
dtime_t SubtractTimeOperator::Operation(dtime_t left, interval_t right) {
  if (right.micros == std::numeric_limits<int64_t>::min()) {
    ThrowIntervalMicrosRange();
  }
  right.micros = -right.micros;
  return AddTimeOperator::Operation<dtime_t, interval_t, dtime_t>(left, right);
}

template<>
dtime_tz_t SubtractTimeOperator::Operation(dtime_tz_t left, interval_t right) {
  if (right.micros == std::numeric_limits<int64_t>::min()) {
    ThrowIntervalMicrosRange();
  }
  right.micros = -right.micros;
  return AddTimeOperator::Operation<dtime_tz_t, interval_t, dtime_tz_t>(left,
                                                                        right);
}

}  // namespace duckdb
