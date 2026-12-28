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

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct AddOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left + right;
  }
};

template<>
float AddOperator::Operation(float left, float right);
template<>
double AddOperator::Operation(double left, double right);
template<>
date_t AddOperator::Operation(date_t left, int32_t right);
template<>
date_t AddOperator::Operation(int32_t left, date_t right);
template<>
timestamp_t AddOperator::Operation(date_t left, dtime_t right);
template<>
timestamp_t AddOperator::Operation(dtime_t left, date_t right);
template<>
timestamp_t AddOperator::Operation(date_t left, dtime_tz_t right);
template<>
timestamp_t AddOperator::Operation(dtime_tz_t left, date_t right);
template<>
interval_t AddOperator::Operation(interval_t left, interval_t right);
template<>
timestamp_t AddOperator::Operation(date_t left, interval_t right);
template<>
timestamp_t AddOperator::Operation(interval_t left, date_t right);
template<>
timestamp_t AddOperator::Operation(timestamp_t left, interval_t right);
template<>
timestamp_t AddOperator::Operation(timestamp_t left, double right);
template<>
timestamp_t AddOperator::Operation(interval_t left, timestamp_t right);

struct TryAddOperator {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    static_assert(SAME_INTEGER_TYPE<TA, TB, TR>,
                  "Unimplemented type for TryAddOperator");
    return !__builtin_add_overflow(left, right, &result);
  }
};

template<>
bool TryAddOperator::Operation(date_t left, int32_t right, date_t& result);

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
    throw OutOfRangeException("Overflow in addition of %s (%s + %s)!",
                              magic_enum::enum_name(GetTypeId<TA>()),
                              NumericHelper::ToString(left),
                              NumericHelper::ToString(right));
  }
};

struct TryDecimalAdd {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    throw InternalException("Unimplemented type for TryDecimalAdd");
  }
};

template<>
bool TryDecimalAdd::Operation(int16_t left, int16_t right, int16_t& result);
template<>
bool TryDecimalAdd::Operation(int32_t left, int32_t right, int32_t& result);
template<>
bool TryDecimalAdd::Operation(int64_t left, int64_t right, int64_t& result);
template<>
bool TryDecimalAdd::Operation(hugeint_t left, hugeint_t right,
                              hugeint_t& result);

struct DecimalAddOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryDecimalAdd::Operation<TA, TB, TR>(left, right, result)) {
      throw OutOfRangeException(
        "Overflow in addition of DECIMAL(18) (%d + %d). You might want to add "
        "an "
        "explicit cast to a bigger decimal.",
        left, right);
    }
    return result;
  }
};

template<>
hugeint_t DecimalAddOverflowCheck::Operation(hugeint_t left, hugeint_t right);

struct AddTimeOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right);
};

template<>
dtime_t AddTimeOperator::Operation(dtime_t left, interval_t right);
template<>
dtime_t AddTimeOperator::Operation(interval_t left, dtime_t right);

template<>
dtime_tz_t AddTimeOperator::Operation(dtime_tz_t left, interval_t right);
template<>
dtime_tz_t AddTimeOperator::Operation(interval_t left, dtime_tz_t right);

}  // namespace duckdb
