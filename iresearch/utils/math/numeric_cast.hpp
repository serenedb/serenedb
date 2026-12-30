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

#include <absl/strings/str_format.h>

#include <cmath>
#include <limits>
#include <type_traits>
#include <utility>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

template<typename T>
T RoundToNearestEven(T value) {
  static_assert(std::is_floating_point_v<T>,
                "RoundToNearestEven requires a floating point type");
  if (!std::isfinite(value)) {
    return value;
  }
  const T truncated = std::trunc(value);
  const T fraction = std::fabs(value - truncated);
  if (fraction < static_cast<T>(0.5)) {
    return truncated;
  }
  const T next =
    value < 0 ? truncated - static_cast<T>(1) : truncated + static_cast<T>(1);
  if (fraction > static_cast<T>(0.5)) {
    return next;
  }
  return std::fmod(truncated, static_cast<T>(2)) == 0 ? truncated : next;
}

template<typename T>
struct MakeUnsigned {
  using type = std::make_unsigned_t<T>;
};

template<>
struct MakeUnsigned<hugeint_t> {
  using type = uhugeint_t;
};

template<>
struct MakeUnsigned<uhugeint_t> {
  using type = uhugeint_t;
};

template<typename TA, typename TB, typename TR>
constexpr bool SAME_INTEGER_TYPE =
  std::is_same_v<TA, TB> && std::is_same_v<TA, TR> && std::is_integral_v<TA> &&
  !std::is_same_v<TA, bool>;

template<typename TO, typename FROM>
[[noreturn]] IRS_NO_INLINE void ThrowNumericCastError(FROM value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Information loss on integer cast: value ", +value,
                          " outside of target range [",
                          +NumericLimits<TO>::Minimum(), ", ",
                          +NumericLimits<TO>::Maximum(), "]"));
}

//! Between two integers, or two values of the same type; checks the range
template<typename TO, typename FROM>
TO NumericCast(FROM value) {
  if constexpr (!std::is_same_v<TO, FROM>) {
    static_assert(std::is_integral_v<TO> &&
                  (std::is_integral_v<FROM> || std::is_enum_v<FROM>));
    using Limits = std::numeric_limits<TO>;
    if (std::cmp_less(+value, +Limits::min()) ||
        std::cmp_greater(+value, +Limits::max())) [[unlikely]] {
      ThrowNumericCastError<TO>(value);
    }
  }
  return static_cast<TO>(value);
}

//! Like NumericCast, but only debug builds check the range
template<typename TO, typename FROM>
TO UnsafeNumericCast(FROM value) {
#ifdef DEBUG
  return NumericCast<TO>(value);
#else
  static_assert(std::is_same_v<TO, FROM> ||
                (std::is_integral_v<TO> &&
                 (std::is_integral_v<FROM> || std::is_enum_v<FROM>)));
  return static_cast<TO>(value);
#endif
}

//! From or to a floating point number, without a check
template<typename TO, typename FROM>
TO LossyNumericCast(FROM value) {
  return static_cast<TO>(value);
}

//! From a floating point number, debug builds check that nothing is lost
template<typename TO, typename FROM>
TO ExactNumericCast(FROM value) {
  static_assert(std::is_floating_point_v<FROM>);
  const auto result = static_cast<TO>(value);
#ifdef DEBUG
  if (value != static_cast<FROM>(result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Information loss on the cast of ",
                            static_cast<double>(value), " to ",
                            static_cast<double>(result)));
  }
#endif
  return result;
}

}  // namespace duckdb
