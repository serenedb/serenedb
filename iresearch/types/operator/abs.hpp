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

#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

struct AbsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return static_cast<TR>(input < 0 ? -input : input);
  }
};

template<>
inline float AbsOperator::Operation(float input) {
  return std::fabs(input);
}

template<>
inline double AbsOperator::Operation(double input) {
  return std::fabs(input);
}

template<>
inline hugeint_t AbsOperator::Operation(hugeint_t input) {
  const hugeint_t zero(0);
  return (input < zero) ? -input : input;
}

struct TryAbsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return AbsOperator::Operation<TA, TR>(input);
  }

  template<typename T>
  [[noreturn]] IRS_NO_INLINE static void ThrowOverflow(T input) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow on abs(", input, ")"));
  }
};

template<>
inline int8_t TryAbsOperator::Operation(int8_t input) {
  if (input == std::numeric_limits<int8_t>::min()) {
    ThrowOverflow(input);
  }
  return AbsOperator::Operation<int8_t, int8_t>(input);
}

template<>
inline int16_t TryAbsOperator::Operation(int16_t input) {
  if (input == std::numeric_limits<int16_t>::min()) {
    ThrowOverflow(input);
  }
  return AbsOperator::Operation<int16_t, int16_t>(input);
}

template<>
inline int32_t TryAbsOperator::Operation(int32_t input) {
  if (input == std::numeric_limits<int32_t>::min()) {
    ThrowOverflow(input);
  }
  return AbsOperator::Operation<int32_t, int32_t>(input);
}

template<>
inline int64_t TryAbsOperator::Operation(int64_t input) {
  if (input == std::numeric_limits<int64_t>::min()) {
    ThrowOverflow(input);
  }
  return AbsOperator::Operation<int64_t, int64_t>(input);
}

template<>
inline hugeint_t TryAbsOperator::Operation(hugeint_t input) {
  if (input == NumericLimits<hugeint_t>::Minimum()) {
    ThrowOverflow(input);
  }
  return AbsOperator::Operation<hugeint_t, hugeint_t>(input);
}

template<>
inline dtime_t TryAbsOperator::Operation(dtime_t input) {
  return dtime_t(TryAbsOperator::Operation<int64_t, int64_t>(input.value));
}

template<>
inline interval_t TryAbsOperator::Operation(interval_t input) {
  return {TryAbsOperator::Operation<int32_t, int32_t>(input.months),
          TryAbsOperator::Operation<int32_t, int32_t>(input.days),
          TryAbsOperator::Operation<int64_t, int64_t>(input.micros)};
}

}  // namespace duckdb
