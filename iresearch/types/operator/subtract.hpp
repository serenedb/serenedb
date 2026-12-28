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

#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct interval_t;
struct date_t;

struct SubtractOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left - right;
  }
};

template<>
float SubtractOperator::Operation(float left, float right);
template<>
double SubtractOperator::Operation(double left, double right);
template<>
interval_t SubtractOperator::Operation(interval_t left, interval_t right);
template<>
int64_t SubtractOperator::Operation(date_t left, date_t right);
template<>
date_t SubtractOperator::Operation(date_t left, int32_t right);
template<>
timestamp_t SubtractOperator::Operation(date_t left, interval_t right);
template<>
timestamp_t SubtractOperator::Operation(timestamp_t left, interval_t right);
template<>
interval_t SubtractOperator::Operation(timestamp_t left, timestamp_t right);
template<>
interval_t SubtractOperator::Operation(dtime_t left, dtime_t right);
template<>
int64_t SubtractOperator::Operation(timestamp_t left, timestamp_t right);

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
    throw OutOfRangeException("Overflow in subtraction of %s (%s - %s)!",
                              magic_enum::enum_name(GetTypeId<TA>()),
                              NumericHelper::ToString(left),
                              NumericHelper::ToString(right));
  }
};

struct TryDecimalSubtract {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    throw InternalException("Unimplemented type for TryDecimalSubtract");
  }
};

template<>
bool TryDecimalSubtract::Operation(int16_t left, int16_t right,
                                   int16_t& result);
template<>
bool TryDecimalSubtract::Operation(int32_t left, int32_t right,
                                   int32_t& result);
template<>
bool TryDecimalSubtract::Operation(int64_t left, int64_t right,
                                   int64_t& result);
template<>
bool TryDecimalSubtract::Operation(hugeint_t left, hugeint_t right,
                                   hugeint_t& result);

struct DecimalSubtractOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryDecimalSubtract::Operation<TA, TB, TR>(left, right, result)) {
      throw OutOfRangeException(
        "Overflow in subtract of DECIMAL(18) (%d - %d). You might want to add "
        "an "
        "explicit cast to a bigger decimal.",
        left, right);
    }
    return result;
  }
};

template<>
hugeint_t DecimalSubtractOverflowCheck::Operation(hugeint_t left,
                                                  hugeint_t right);

template<>
inline bool TrySubtractOperator::Operation(timestamp_t left, timestamp_t right,
                                           int64_t& result) {
  return TrySubtractOperator::Operation(left.value, right.value, result);
}

struct SubtractTimeOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right);
};

template<>
dtime_t SubtractTimeOperator::Operation(dtime_t left, interval_t right);

template<>
dtime_tz_t SubtractTimeOperator::Operation(dtime_tz_t left, interval_t right);

}  // namespace duckdb
