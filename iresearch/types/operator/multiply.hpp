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

struct interval_t;

struct MultiplyOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left * right;
  }
};

template<>
float MultiplyOperator::Operation(float left, float right);
template<>
double MultiplyOperator::Operation(double left, double right);
template<>
interval_t MultiplyOperator::Operation(interval_t left, int64_t right);
template<>
interval_t MultiplyOperator::Operation(int64_t left, interval_t right);
template<>
interval_t MultiplyOperator::Operation(interval_t left, double right);
template<>
interval_t MultiplyOperator::Operation(double left, interval_t right);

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

template<>
bool TryMultiplyOperator::Operation(interval_t left, double right,
                                    interval_t& result);
bool TryDivideInterval(interval_t left, double right, interval_t& result);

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
    throw OutOfRangeException("Overflow in multiplication of %s (%s * %s)!",
                              magic_enum::enum_name(GetTypeId<TA>()),
                              NumericHelper::ToString(left),
                              NumericHelper::ToString(right));
  }
};

struct TryDecimalMultiply {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    throw InternalException("Unimplemented type for TryDecimalMultiply");
  }
};

template<>
bool TryDecimalMultiply::Operation(int16_t left, int16_t right,
                                   int16_t& result);
template<>
bool TryDecimalMultiply::Operation(int32_t left, int32_t right,
                                   int32_t& result);
template<>
bool TryDecimalMultiply::Operation(int64_t left, int64_t right,
                                   int64_t& result);
template<>
bool TryDecimalMultiply::Operation(hugeint_t left, hugeint_t right,
                                   hugeint_t& result);

struct DecimalMultiplyOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!TryDecimalMultiply::Operation<TA, TB, TR>(left, right, result)) {
      throw OutOfRangeException(
        "Overflow in multiplication of DECIMAL(18) (%d * %d). You might want "
        "to add an "
        "explicit cast to a bigger decimal.",
        left, right);
    }
    return result;
  }
};

template<>
hugeint_t DecimalMultiplyOverflowCheck::Operation(hugeint_t left,
                                                  hugeint_t right);

}  // namespace duckdb
