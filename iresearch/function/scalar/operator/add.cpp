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

#include "iresearch/common/operator/add.hpp"

#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// + [add]
//===--------------------------------------------------------------------===//
template<>
float AddOperator::Operation(float left, float right) {
  auto result = left + right;
  return result;
}

template<>
double AddOperator::Operation(double left, double right) {
  auto result = left + right;
  return result;
}

template<>
interval_t AddOperator::Operation(interval_t left, interval_t right) {
  interval_t result;
  if (!TryAddOperator::Operation(left.months, right.months, result.months) ||
      !TryAddOperator::Operation(left.days, right.days, result.days) ||
      !TryAddOperator::Operation(left.micros, right.micros, result.micros)) {
    Interval::ThrowOutOfRange();
  }
  return result;
}

template<>
date_t AddOperator::Operation(date_t left, int32_t right) {
  date_t result;
  if (!TryAddOperator::Operation(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Date out of range"));
  }
  return result;
}

template<>
date_t AddOperator::Operation(int32_t left, date_t right) {
  return AddOperator::Operation<date_t, int32_t, date_t>(right, left);
}

template<>
timestamp_t AddOperator::Operation(date_t left, dtime_t right) {
  if (left == date_t::infinity()) {
    return timestamp_t::infinity();
  } else if (left == date_t::ninfinity()) {
    return timestamp_t::ninfinity();
  }
  timestamp_t result;
  if (!Timestamp::TryFromDatetime(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Timestamp out of range"));
  }
  return result;
}

template<>
timestamp_t AddOperator::Operation(date_t left, dtime_tz_t right) {
  if (left == date_t::infinity()) {
    return timestamp_t::infinity();
  } else if (left == date_t::ninfinity()) {
    return timestamp_t::ninfinity();
  }
  timestamp_t result;
  if (!Timestamp::TryFromDatetime(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Timestamp with time zone out of range"));
  }
  return result;
}

template<>
timestamp_t AddOperator::Operation(dtime_t left, date_t right) {
  return AddOperator::Operation<date_t, dtime_t, timestamp_t>(right, left);
}

template<>
timestamp_t AddOperator::Operation(dtime_tz_t left, date_t right) {
  return AddOperator::Operation<date_t, dtime_tz_t, timestamp_t>(right, left);
}

template<>
timestamp_t AddOperator::Operation(date_t left, interval_t right) {
  if (left == date_t::infinity()) {
    return timestamp_t::infinity();
  }
  if (left == date_t::ninfinity()) {
    return timestamp_t::ninfinity();
  }
  return Interval::Add(Timestamp::FromDatetime(left, dtime_t(0)), right);
}

template<>
timestamp_t AddOperator::Operation(interval_t left, date_t right) {
  return AddOperator::Operation<date_t, interval_t, timestamp_t>(right, left);
}

template<>
timestamp_t AddOperator::Operation(timestamp_t left, interval_t right) {
  return Interval::Add(left, right);
}

template<>
timestamp_t AddOperator::Operation(interval_t left, timestamp_t right) {
  return AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(right,
                                                                      left);
}

template<>
timestamp_t AddOperator::Operation(timestamp_t left, double right) {
  timestamp_t result;
  if (!TryAddOperator::Operation(left.value, int64_t(right), result.value)) {
    throw OutOfRangeException("Overflow in timestamp addition");
  }
  return result;
}

//===--------------------------------------------------------------------===//
// + [add] with overflow check
//===--------------------------------------------------------------------===//

template<>
bool TryAddOperator::Operation(date_t left, int32_t right, date_t& result) {
  if (left == date_t::infinity() || left == date_t::ninfinity()) {
    result = date_t(left);
    return true;
  }
  int32_t days;
  if (!TryAddOperator::Operation(left.days, right, days)) {
    return false;
  }
  result.days = days;
  return result.IsFinite();
}

//===--------------------------------------------------------------------===//
// add decimal with overflow check
//===--------------------------------------------------------------------===//
template<typename T, T min, T max>
static bool TryDecimalAddTemplated(T left, T right, T& result) {
  if (right < 0) {
    if (min - right > left) {
      return false;
    }
  } else {
    if (max - right < left) {
      return false;
    }
  }
  result = left + right;
  return true;
}

template<>
bool TryDecimalAdd::Operation(int16_t left, int16_t right, int16_t& result) {
  return TryDecimalAddTemplated<int16_t, -9999, 9999>(left, right, result);
}

template<>
bool TryDecimalAdd::Operation(int32_t left, int32_t right, int32_t& result) {
  return TryDecimalAddTemplated<int32_t, -999999999, 999999999>(left, right,
                                                                result);
}

template<>
bool TryDecimalAdd::Operation(int64_t left, int64_t right, int64_t& result) {
  return TryDecimalAddTemplated<int64_t, -999999999999999999,
                                999999999999999999>(left, right, result);
}

template<>
bool TryDecimalAdd::Operation(hugeint_t left, hugeint_t right,
                              hugeint_t& result) {
  if (!TryAddOperator::Operation(left, right, result)) {
    return false;
  }
  if (result <= -Hugeint::POWERS_OF_TEN[38] ||
      result >= Hugeint::POWERS_OF_TEN[38]) {
    return false;
  }
  return true;
}

template<>
hugeint_t DecimalAddOverflowCheck::Operation(hugeint_t left, hugeint_t right) {
  hugeint_t result;
  if (!TryDecimalAdd::Operation(left, right, result)) {
    throw OutOfRangeException("Overflow in addition of DECIMAL(38) (%s + %s);",
                              left.ToString(), right.ToString());
  }
  return result;
}

//===--------------------------------------------------------------------===//
// add time operator
//===--------------------------------------------------------------------===//
template<>
dtime_t AddTimeOperator::Operation(dtime_t left, interval_t right) {
  date_t date(0);
  return Interval::Add(left, right, date);
}

template<>
dtime_t AddTimeOperator::Operation(interval_t left, dtime_t right) {
  return AddTimeOperator::Operation<dtime_t, interval_t, dtime_t>(right, left);
}

template<>
dtime_tz_t AddTimeOperator::Operation(dtime_tz_t left, interval_t right) {
  date_t date(0);
  return Interval::Add(left, right, date);
}

template<>
dtime_tz_t AddTimeOperator::Operation(interval_t left, dtime_tz_t right) {
  return AddTimeOperator::Operation<dtime_tz_t, interval_t, dtime_tz_t>(right,
                                                                        left);
}

}  // namespace duckdb
