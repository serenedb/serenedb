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
#include <string_view>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/overflow_check.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct TrySubtractOperator {
  static constexpr std::string_view kName = "subtraction";
  static constexpr std::string_view kSign = " - ";

  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    static_assert(SAME_INTEGER_TYPE<TA, TB, TR>,
                  "Unimplemented type for TrySubtractOperator");
    return !__builtin_sub_overflow(left, right, &result);
  }

  [[noreturn]] static void ThrowDecimalOverflow(int64_t left, int64_t right);
  [[noreturn]] static void ThrowDecimalOverflow(hugeint_t left,
                                                hugeint_t right);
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
  static TR Operation(TA left, TB right) {
    return left - right;
  }
};

template<>
inline int64_t SubtractOperator::Operation(date_t left, date_t right) {
  if (!left.IsFinite() || !right.IsFinite()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("cannot subtract infinite dates"));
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

using SubtractOperatorOverflowCheck = OverflowCheck<TrySubtractOperator>;
using TryDecimalSubtract = TryDecimal<TrySubtractOperator>;
using DecimalSubtractOverflowCheck = DecimalOverflowCheck<TrySubtractOperator>;

struct SubtractTimeOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right) {
    if (right.micros == std::numeric_limits<int64_t>::min()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval micros value out of range"));
    }
    right.micros = -right.micros;
    return AddTimeOperator::Operation<TA, TB, TR>(left, right);
  }
};

}  // namespace duckdb
