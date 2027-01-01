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

#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/compiler.hpp"

namespace duckdb {

//! The uhugeint class contains static operations for the UINT128 type
class Uhugeint {
 public:
  template<typename T>
  static bool TryCast(uhugeint_t input, T& result) {
    if constexpr (std::is_same_v<T, uhugeint_t>) {
      result = input;
    } else if constexpr (std::is_same_v<T, hugeint_t>) {
      if (!std::in_range<int64_t>(input.upper)) {
        return false;
      }
      result = hugeint_t(static_cast<int64_t>(input.upper), input.lower);
    } else if constexpr (std::is_floating_point_v<T>) {
      result = uhugeint_t::ToFloat<T>(input.ToUint128());
    } else {
      if (input.upper != 0 || !std::in_range<T>(input.lower)) {
        return false;
      }
      result = static_cast<T>(input.lower);
    }
    return true;
  }

  template<typename T>
  static T Cast(uhugeint_t input) {
    T result = 0;
    TryCast(input, result);
    return result;
  }

  template<typename T>
  static bool TryConvert(T value, uhugeint_t& result) {
    if constexpr (std::is_same_v<T, uhugeint_t>) {
      result = value;
    } else if constexpr (std::is_floating_point_v<T>) {
      if (!(value >= 0 && value < 0x1p128)) {
        return false;
      }
      result = uhugeint_t::FromUint128(uhugeint_t::FromFloat(value));
    } else {
      if constexpr (std::is_signed_v<T>) {
        if (value < 0) {
          return false;
        }
      }
      result = uhugeint_t(static_cast<uint64_t>(value));
    }
    return true;
  }

  template<typename T>
  static uhugeint_t Convert(T value) {
    uhugeint_t result;
    if (!TryConvert(value, result)) {  // LCOV_EXCL_START
      ThrowConvertOutOfRange(double(value), GetTypeId<T>());
    }  // LCOV_EXCL_STOP
    return result;
  }

  template<typename T>
  IRS_FORCE_INLINE static uhugeint_t Distance(T high, T low) {
    if constexpr (sizeof(T) == sizeof(uhugeint_t)) {
      return uhugeint_t(static_cast<uint64_t>(high.upper), high.lower) -
             uhugeint_t(static_cast<uint64_t>(low.upper), low.lower);
    } else {
      using Unsigned = std::make_unsigned_t<
        std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>>;
      return uhugeint_t(0, static_cast<Unsigned>(static_cast<Unsigned>(high) -
                                                 static_cast<Unsigned>(low)));
    }
  }

  [[noreturn, gnu::noinline]] static void ThrowConvertOutOfRange(
    double value, PhysicalType source);
  [[noreturn, gnu::noinline]] static void ThrowOutOfRange(std::string_view what,
                                                          uhugeint_t lhs,
                                                          std::string_view op,
                                                          uhugeint_t rhs);

  static bool TryMultiply(uhugeint_t lhs, uhugeint_t rhs, uhugeint_t& result) {
    if ((lhs.upper | rhs.upper) == 0) [[likely]] {
      result = uhugeint_t::FromUint128(absl::uint128(lhs.lower) * rhs.lower);
      return true;
    }
    if (lhs.upper != 0 && rhs.upper != 0) {
      return false;
    }
    const auto low = absl::uint128(lhs.lower) * rhs.lower;
    const auto factor = lhs.upper != 0 ? rhs.lower : lhs.lower;
    uint64_t cross;
    if (__builtin_mul_overflow(lhs.upper | rhs.upper, factor, &cross)) {
      return false;
    }
    uint64_t upper;
    if (__builtin_add_overflow(absl::Uint128High64(low), cross, &upper)) {
      return false;
    }
    result = uhugeint_t(upper, absl::Uint128Low64(low));
    return true;
  }

  static bool TryAddInPlace(uhugeint_t& lhs, uhugeint_t rhs) {
    uint64_t upper;
    auto carry = __builtin_add_overflow(lhs.lower, rhs.lower, &lhs.lower);
    auto overflow = __builtin_add_overflow(lhs.upper, rhs.upper, &upper);
    overflow |= __builtin_add_overflow(upper, uint64_t(carry), &lhs.upper);
    return !overflow;
  }

  static uhugeint_t Add(uhugeint_t lhs, uhugeint_t rhs) {
    uhugeint_t result = lhs;
    if (!TryAddInPlace(result, rhs)) {
      ThrowOutOfRange("Overflow in UHUGEINT addition", lhs, "+", rhs);
    }
    return result;
  }

  static bool TrySubtractInPlace(uhugeint_t& lhs, uhugeint_t rhs) {
    uint64_t upper;
    auto borrow = __builtin_sub_overflow(lhs.lower, rhs.lower, &lhs.lower);
    auto overflow = __builtin_sub_overflow(lhs.upper, rhs.upper, &upper);
    overflow |= __builtin_sub_overflow(upper, uint64_t(borrow), &lhs.upper);
    return !overflow;
  }

  static uhugeint_t Subtract(uhugeint_t lhs, uhugeint_t rhs) {
    uhugeint_t result = lhs;
    if (!TrySubtractInPlace(result, rhs)) {
      ThrowOutOfRange("Underflow in UHUGEINT subtraction", lhs, "-", rhs);
    }
    return result;
  }
};

}  // namespace duckdb
