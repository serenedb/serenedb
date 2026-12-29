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

#include <limits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct TrySubtractOperator {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    static_assert(SAME_INTEGER_TYPE<TA, TB, TR>,
                  "Unimplemented type for TrySubtractOperator");
    return !__builtin_sub_overflow(left, right, &result);
  }
};

template<>
inline bool TrySubtractOperator::Operation(hugeint_t left, hugeint_t right,
                                           hugeint_t& result) {
  result = left;
  return Hugeint::TrySubtractInPlace(result, right);
}

template<>
inline bool TrySubtractOperator::Operation(uhugeint_t left, uhugeint_t right,
                                           uhugeint_t& result) {
  result = left;
  return Uhugeint::TrySubtractInPlace(result, right);
}

template<>
inline bool TrySubtractOperator::Operation(timestamp_t left, timestamp_t right,
                                           int64_t& result) {
  return TrySubtractOperator::Operation(left.value, right.value, result);
}

struct SubtractOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left - right;
  }

  [[noreturn, gnu::cold, gnu::noinline]] static void ThrowInfiniteDates();
};

template<>
inline int64_t SubtractOperator::Operation(date_t left, date_t right) {
  if (!left.IsFinite() || !right.IsFinite()) {
    ThrowInfiniteDates();
  }
  return int64_t(left.days) - int64_t(right.days);
}

template<>
inline date_t SubtractOperator::Operation(date_t left, int32_t right) {
  if (!left.IsFinite()) {
    return left;
  }
  date_t result;
  if (!TrySubtractOperator::Operation(left.days, right, result.days) ||
      !result.IsFinite()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Date out of range"));
  }
  return result;
}

template<>
inline interval_t SubtractOperator::Operation(interval_t left,
                                              interval_t right) {
  interval_t result;
  if (!TrySubtractOperator::Operation(left.months, right.months,
                                      result.months)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval months subtraction out of range"));
  }
  if (!TrySubtractOperator::Operation(left.days, right.days, result.days)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval days subtraction out of range"));
  }
  if (!TrySubtractOperator::Operation(left.micros, right.micros,
                                      result.micros)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval micros subtraction out of range"));
  }
  return result;
}

template<>
inline timestamp_t SubtractOperator::Operation(date_t left, interval_t right) {
  return AddOperator::Operation<date_t, interval_t, timestamp_t>(
    left, Interval::Invert(right));
}

template<>
inline timestamp_t SubtractOperator::Operation(timestamp_t left,
                                               interval_t right) {
  return AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(
    left, Interval::Invert(right));
}

template<>
inline interval_t SubtractOperator::Operation(dtime_t left, dtime_t right) {
  return {0, 0, left.value - right.value};
}

template<>
inline interval_t SubtractOperator::Operation(timestamp_t left,
                                              timestamp_t right) {
  return Interval::GetDifference(left, right);
}

template<>
inline int64_t SubtractOperator::Operation(timestamp_t left,
                                           timestamp_t right) {
  int64_t result;
  if (!TrySubtractOperator::Operation(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in timestamp subtraction"));
  }
  return result;
}

struct SubtractOperatorOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TrySubtractOperator::Operation(left, right, result)) {
      ThrowOverflow(left, right);
    }
    return result;
  }

  template<typename TA, typename TB>
  [[noreturn, gnu::noinline]] static void ThrowOverflow(TA left, TB right) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in subtraction of ",
                            magic_enum::enum_name(GetTypeId<TA>()), " (",
                            NumericHelper::ToString(left), " - ",
                            NumericHelper::ToString(right), ")!"));
  }
};

struct TryDecimalSubtract {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unimplemented type for TryDecimalSubtract"));
  }
};

template<typename T, T min, T max>
bool TryDecimalSubtractTemplated(T left, T right, T& result) {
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
inline bool TryDecimalSubtract::Operation(int16_t left, int16_t right,
                                          int16_t& result) {
  return TryDecimalSubtractTemplated<int16_t, -9999, 9999>(left, right, result);
}

template<>
inline bool TryDecimalSubtract::Operation(int32_t left, int32_t right,
                                          int32_t& result) {
  return TryDecimalSubtractTemplated<int32_t, -999999999, 999999999>(
    left, right, result);
}

template<>
inline bool TryDecimalSubtract::Operation(int64_t left, int64_t right,
                                          int64_t& result) {
  return TryDecimalSubtractTemplated<int64_t, -999999999999999999,
                                     999999999999999999>(left, right, result);
}

template<>
inline bool TryDecimalSubtract::Operation(hugeint_t left, hugeint_t right,
                                          hugeint_t& result) {
  return TrySubtractOperator::Operation(left, right, result) &&
         result > -Hugeint::POWERS_OF_TEN[38] &&
         result < Hugeint::POWERS_OF_TEN[38];
}

struct DecimalSubtractOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryDecimalSubtract::Operation<TA, TB, TR>(left, right, result)) {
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
inline hugeint_t DecimalSubtractOverflowCheck::Operation(hugeint_t left,
                                                         hugeint_t right) {
  hugeint_t result;
  if (!TryDecimalSubtract::Operation(left, right, result)) {
    ThrowOverflow(left, right);
  }
  return result;
}

struct SubtractTimeOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right);
};

template<>
inline dtime_t SubtractTimeOperator::Operation(dtime_t left, interval_t right) {
  if (right.micros == std::numeric_limits<int64_t>::min()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval micros value out of range"));
  }
  right.micros = -right.micros;
  return AddTimeOperator::Operation<dtime_t, interval_t, dtime_t>(left, right);
}

template<>
inline dtime_tz_t SubtractTimeOperator::Operation(dtime_tz_t left,
                                                  interval_t right) {
  if (right.micros == std::numeric_limits<int64_t>::min()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval micros value out of range"));
  }
  right.micros = -right.micros;
  return AddTimeOperator::Operation<dtime_tz_t, interval_t, dtime_tz_t>(left,
                                                                        right);
}

}  // namespace duckdb
