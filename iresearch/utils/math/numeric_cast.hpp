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
#include <type_traits>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

template<typename T>
T RoundToNearestEven(T value) {
  static_assert(std::is_floating_point<T>::value,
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
struct MakeSigned {
  using type = typename std::make_signed<T>::type;
};

template<>
struct MakeSigned<hugeint_t> {
  using type = hugeint_t;
};

template<>
struct MakeSigned<uhugeint_t> {
  using type = hugeint_t;
};

template<typename T>
struct MakeUnsigned {
  using type = typename std::make_unsigned<T>::type;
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
[[noreturn]] static void ThrowNumericCastError(FROM in, TO minval, TO maxval) {
  const auto print = [](auto value) {
    if constexpr (std::is_same_v<decltype(value), char>) {
      return static_cast<int>(value);
    } else {
      return value;
    }
  };
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Information loss on integer cast: value ", print(in),
                          " outside of target range [", print(minval), ", ",
                          print(maxval), "]"));
}

template<typename TO, typename FROM, bool are_same_type>
struct NumericCastImpl;

template<typename TO, typename FROM>
struct NumericCastImpl<TO, FROM, true> {
  static TO Convert(FROM val) { return static_cast<TO>(val); }
};

template<typename TO, typename FROM>
struct NumericCastImpl<TO, FROM, false> {
  static TO Convert(FROM val) {
    // some dance around signed-unsigned integer comparison below
    auto minval = NumericLimits<TO>::Minimum();
    auto maxval = NumericLimits<TO>::Maximum();
    auto unsigned_in = static_cast<typename MakeUnsigned<FROM>::type>(val);
    auto unsigned_min = static_cast<typename MakeUnsigned<TO>::type>(minval);
    auto unsigned_max = static_cast<typename MakeUnsigned<TO>::type>(maxval);
    auto signed_in = static_cast<typename MakeSigned<FROM>::type>(val);
    auto signed_min = static_cast<typename MakeSigned<TO>::type>(minval);
    auto signed_max = static_cast<typename MakeSigned<TO>::type>(maxval);

    if (!NumericLimits<FROM>::IsSigned() && !NumericLimits<TO>::IsSigned() &&
        (unsigned_in < unsigned_min || unsigned_in > unsigned_max)) {
      ThrowNumericCastError(val, static_cast<TO>(unsigned_min),
                            static_cast<TO>(unsigned_max));
    }

    if (NumericLimits<FROM>::IsSigned() && NumericLimits<TO>::IsSigned() &&
        (signed_in < signed_min || signed_in > signed_max)) {
      ThrowNumericCastError(val, static_cast<TO>(signed_min),
                            static_cast<TO>(signed_max));
    }

    if (NumericLimits<FROM>::IsSigned() != NumericLimits<TO>::IsSigned() &&
        (signed_in < signed_min || unsigned_in > unsigned_max)) {
      ThrowNumericCastError(val, static_cast<TO>(signed_min),
                            static_cast<TO>(unsigned_max));
    }

    return static_cast<TO>(val);
  }
};

// NumericCast
// When: between same types, or when both types are integral
// Checks: perform checked casts on range
template<
  typename TO, typename FROM,
  typename = typename std::enable_if<(NumericLimits<TO>::IsIntegral() &&
                                      NumericLimits<FROM>::IsIntegral()) ||
                                     std::is_same<TO, FROM>::value>::type>
TO NumericCast(FROM val) {
  return NumericCastImpl<TO, FROM, std::is_same<TO, FROM>::value>::Convert(val);
}

// UnsafeNumericCast
// When: between same types, or when both types are integral
// Checks: perform checked casts on range (in DEBUG) otherwise no checks
template<
  typename TO, typename FROM,
  typename = typename std::enable_if<(NumericLimits<TO>::IsIntegral() &&
                                      NumericLimits<FROM>::IsIntegral()) ||
                                     std::is_same<TO, FROM>::value>::type>
TO UnsafeNumericCast(FROM in) {
#if defined(DEBUG) || defined(UNSAFE_NUMERIC_CAST)
  return NumericCast<TO, FROM>(in);
#endif
  return static_cast<TO>(in);
}

// LossyNumericCast
// When: between double/float to other convertible types
// Checks: no checks performed (at the moment, to be improved adding range
// checks)
template<typename TO, typename FROM>
TO LossyNumericCast(FROM val) {
  return static_cast<TO>(val);
}

// ExactNumericCast
// When: between double/float to other convertible types
// Checks: perform checks that casts are invertible (in DEBUG) otherwise no
// checks

template<typename TO>
TO ExactNumericCast(double val) {
  auto res = LossyNumericCast<TO>(val);
#if defined(DEBUG) || defined(UNSAFE_NUMERIC_CAST)
  if (val != double(res)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(absl::StrFormat("Information loss on double cast: value %f "
                              "outside of target range [%f, %f]",
                              val, double(res), double(res))));
  }
#endif
  return res;
}

template<typename TO>
TO ExactNumericCast(float val) {
  auto res = LossyNumericCast<TO>(val);
#if defined(DEBUG) || defined(UNSAFE_NUMERIC_CAST)
  if (val != float(res)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(absl::StrFormat("Information loss on float cast: value %f "
                              "outside of target range [%f, %f]",
                              val, float(res), float(res))));
  }
#endif
  return res;
}

}  // namespace duckdb
