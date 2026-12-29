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

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct TryAddOperator {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    static_assert(SAME_INTEGER_TYPE<TA, TB, TR>,
                  "Unimplemented type for TryAddOperator");
    return !__builtin_add_overflow(left, right, &result);
  }
};

template<>
inline bool TryAddOperator::Operation(uhugeint_t left, uhugeint_t right,
                                      uhugeint_t& result) {
  if (!Uhugeint::TryAddInPlace(left, right)) {
    return false;
  }
  result = left;
  return true;
}

template<>
inline bool TryAddOperator::Operation(hugeint_t left, hugeint_t right,
                                      hugeint_t& result) {
  if (!Hugeint::TryAddInPlace(left, right)) {
    return false;
  }
  result = left;
  return true;
}

struct AddOperatorOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryAddOperator::Operation(left, right, result)) {
      ThrowOverflow(left, right);
    }
    return result;
  }

  template<typename TA, typename TB>
  [[noreturn, gnu::noinline]] static void ThrowOverflow(TA left, TB right) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in addition of ",
                            magic_enum::enum_name(GetTypeId<TA>()), " (",
                            NumericHelper::ToString(left), " + ",
                            NumericHelper::ToString(right), ")!"));
  }
};

template<>
inline bool TryAddOperator::Operation(date_t left, int32_t right,
                                      date_t& result) {
  if (!left.IsFinite()) {
    result = left;
    return true;
  }
  return TryAddOperator::Operation(left.days, right, result.days) &&
         result.IsFinite();
}

struct AddOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left + right;
  }
};

template<>
inline interval_t AddOperator::Operation(interval_t left, interval_t right) {
  if (!TryAddOperator::Operation(left.months, right.months, left.months) ||
      !TryAddOperator::Operation(left.days, right.days, left.days) ||
      !TryAddOperator::Operation(left.micros, right.micros, left.micros)) {
    Interval::ThrowOutOfRange();
  }
  return left;
}

template<>
inline date_t AddOperator::Operation(date_t left, int32_t right) {
  date_t result;
  if (!TryAddOperator::Operation(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Date out of range"));
  }
  return result;
}

template<>
inline date_t AddOperator::Operation(int32_t left, date_t right) {
  return AddOperator::Operation<date_t, int32_t, date_t>(right, left);
}

template<>
inline timestamp_t AddOperator::Operation(date_t left, dtime_t right) {
  if (left == date_t::infinity()) {
    return timestamp_t::infinity();
  }
  if (left == date_t::ninfinity()) {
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
inline timestamp_t AddOperator::Operation(date_t left, dtime_tz_t right) {
  if (left == date_t::infinity()) {
    return timestamp_t::infinity();
  }
  if (left == date_t::ninfinity()) {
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
inline timestamp_t AddOperator::Operation(dtime_t left, date_t right) {
  return AddOperator::Operation<date_t, dtime_t, timestamp_t>(right, left);
}

template<>
inline timestamp_t AddOperator::Operation(dtime_tz_t left, date_t right) {
  return AddOperator::Operation<date_t, dtime_tz_t, timestamp_t>(right, left);
}

template<>
inline timestamp_t AddOperator::Operation(date_t left, interval_t right) {
  if (left == date_t::infinity()) {
    return timestamp_t::infinity();
  }
  if (left == date_t::ninfinity()) {
    return timestamp_t::ninfinity();
  }
  return Interval::Add(Timestamp::FromDatetime(left, dtime_t(0)), right);
}

template<>
inline timestamp_t AddOperator::Operation(interval_t left, date_t right) {
  return AddOperator::Operation<date_t, interval_t, timestamp_t>(right, left);
}

template<>
inline timestamp_t AddOperator::Operation(timestamp_t left, interval_t right) {
  return Interval::Add(left, right);
}

template<>
inline timestamp_t AddOperator::Operation(interval_t left, timestamp_t right) {
  return AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(right,
                                                                      left);
}

template<>
inline timestamp_t AddOperator::Operation(timestamp_t left, double right) {
  timestamp_t result;
  if (!TryAddOperator::Operation(left.value, int64_t(right), result.value)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in timestamp addition"));
  }
  return result;
}

struct TryDecimalAdd {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unimplemented type for TryDecimalAdd"));
  }
};

template<typename T, T min, T max>
bool TryDecimalAddTemplated(T left, T right, T& result) {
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
inline bool TryDecimalAdd::Operation(int16_t left, int16_t right,
                                     int16_t& result) {
  return TryDecimalAddTemplated<int16_t, -9999, 9999>(left, right, result);
}

template<>
inline bool TryDecimalAdd::Operation(int32_t left, int32_t right,
                                     int32_t& result) {
  return TryDecimalAddTemplated<int32_t, -999999999, 999999999>(left, right,
                                                                result);
}

template<>
inline bool TryDecimalAdd::Operation(int64_t left, int64_t right,
                                     int64_t& result) {
  return TryDecimalAddTemplated<int64_t, -999999999999999999,
                                999999999999999999>(left, right, result);
}

template<>
inline bool TryDecimalAdd::Operation(hugeint_t left, hugeint_t right,
                                     hugeint_t& result) {
  return TryAddOperator::Operation(left, right, result) &&
         result > -Hugeint::POWERS_OF_TEN[38] &&
         result < Hugeint::POWERS_OF_TEN[38];
}

struct DecimalAddOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryDecimalAdd::Operation<TA, TB, TR>(left, right, result)) {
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
inline hugeint_t DecimalAddOverflowCheck::Operation(hugeint_t left,
                                                    hugeint_t right) {
  hugeint_t result;
  if (!TryDecimalAdd::Operation(left, right, result)) {
    ThrowOverflow(left, right);
  }
  return result;
}

struct AddTimeOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right);
};

template<>
inline dtime_t AddTimeOperator::Operation(dtime_t left, interval_t right) {
  date_t date(0);
  return Interval::Add(left, right, date);
}

template<>
inline dtime_t AddTimeOperator::Operation(interval_t left, dtime_t right) {
  return AddTimeOperator::Operation<dtime_t, interval_t, dtime_t>(right, left);
}

template<>
inline dtime_tz_t AddTimeOperator::Operation(dtime_tz_t left,
                                             interval_t right) {
  date_t date(0);
  return Interval::Add(left, right, date);
}

template<>
inline dtime_tz_t AddTimeOperator::Operation(interval_t left,
                                             dtime_tz_t right) {
  return AddTimeOperator::Operation<dtime_tz_t, interval_t, dtime_tz_t>(right,
                                                                        left);
}

}  // namespace duckdb
