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
#include <type_traits>
#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

//! The Hugeint class contains static operations for the INT128 type
class Hugeint {
 public:
  //! Convert a hugeint object to a string
  static std::string ToString(hugeint_t input);

  template<typename T>
  static bool TryCast(hugeint_t input, T& result) {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      result = input;
    } else if constexpr (std::is_same_v<T, uhugeint_t>) {
      if (input.upper < 0) {
        return false;
      }
      result = uhugeint_t(static_cast<uint64_t>(input.upper), input.lower);
    } else if constexpr (std::is_floating_point_v<T>) {
      result = input.FitsInt64()
                 ? static_cast<T>(static_cast<int64_t>(input.lower))
                 : static_cast<T>(static_cast<__int128>(input.ToInt128()));
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      if (input.upper != 0) {
        return false;
      }
      result = input.lower;
    } else {
      const auto value = static_cast<int64_t>(input.lower);
      if (!input.FitsInt64() || !std::in_range<T>(value)) {
        return false;
      }
      result = static_cast<T>(value);
    }
    return true;
  }

  template<typename T>
  static T Cast(hugeint_t input) {
    T result = 0;
    TryCast(input, result);
    return result;
  }

  template<typename T>
  static bool TryConvert(T value, hugeint_t& result) {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      result = value;
    } else if constexpr (std::is_floating_point_v<T>) {
      if (!(std::abs(value) < T{0x1p127})) {
        return false;
      }
      result = hugeint_t::FromInt128(static_cast<__int128>(value));
    } else if constexpr (std::is_signed_v<T>) {
      result = hugeint_t(static_cast<int64_t>(value));
    } else {
      result = hugeint_t(0, static_cast<uint64_t>(value));
    }
    return true;
  }

  template<typename T>
  static hugeint_t Convert(T value) {
    hugeint_t result;
    if (!TryConvert(value, result)) {  // LCOV_EXCL_START
      throw OutOfRangeException(double(value), GetTypeId<T>(),
                                GetTypeId<hugeint_t>());
    }  // LCOV_EXCL_STOP
    return result;
  }

  static bool TryNegate(hugeint_t input, hugeint_t& result) {
    if (input.upper == std::numeric_limits<int64_t>::min() &&
        input.lower == 0) {
      return false;
    }
    result = -input;
    return true;
  }

  static void NegateInPlace(hugeint_t& input) {
    if (!TryNegate(input, input)) {
      ThrowNegateOutOfRange();
    }
  }
  [[noreturn, gnu::noinline]] static void ThrowNegateOutOfRange();
  [[noreturn, gnu::noinline]] static void ThrowOutOfRange(const char* format,
                                                          hugeint_t lhs,
                                                          hugeint_t rhs);

  static hugeint_t Negate(hugeint_t input) {
    NegateInPlace(input);
    return input;
  }

  static bool TryMultiply(hugeint_t lhs, hugeint_t rhs, hugeint_t& result) {
    if (lhs.FitsInt64() && rhs.FitsInt64()) [[likely]] {
      result =
        hugeint_t::FromInt128(absl::int128(static_cast<int64_t>(lhs.lower)) *
                              static_cast<int64_t>(rhs.lower));
      return true;
    }
    const auto lhs_sign =
      hugeint_t(lhs.upper >> 63, static_cast<uint64_t>(lhs.upper >> 63));
    const auto rhs_sign =
      hugeint_t(rhs.upper >> 63, static_cast<uint64_t>(rhs.upper >> 63));
    const auto left = ((lhs ^ lhs_sign) - lhs_sign).ToUint128();
    const auto right = ((rhs ^ rhs_sign) - rhs_sign).ToUint128();
    const auto left_high = absl::Uint128High64(left);
    const auto right_high = absl::Uint128High64(right);
    if (left_high != 0 && right_high != 0) {
      return false;
    }
    const auto narrow =
      left_high != 0 ? absl::Uint128Low64(right) : absl::Uint128Low64(left);
    const auto wide_low =
      left_high != 0 ? absl::Uint128Low64(left) : absl::Uint128Low64(right);
    const auto low = absl::uint128(wide_low) * narrow;
    const auto high = absl::uint128(left_high | right_high) * narrow;
    uint64_t top;
    if (absl::Uint128High64(high) != 0 ||
        __builtin_add_overflow(absl::Uint128High64(low),
                               absl::Uint128Low64(high), &top)) {
      return false;
    }
    const auto sign = lhs_sign ^ rhs_sign;
    const auto product = absl::MakeUint128(top, absl::Uint128Low64(low));
    if (top >> 63 != 0 &&
        (sign.upper == 0 || product != absl::uint128(1) << 127)) {
      return false;
    }
    result = (hugeint_t::FromUint128(product) ^ sign) - sign;
    return true;
  }

  static hugeint_t Multiply(hugeint_t lhs, hugeint_t rhs) {
    hugeint_t result;
    if (!TryMultiply(lhs, rhs, result)) {
      ThrowOutOfRange("Overflow in HUGEINT multiplication: %s * %s", lhs, rhs);
    }
    return result;
  }

  static bool TryDivMod(hugeint_t lhs, hugeint_t rhs, hugeint_t& result,
                        hugeint_t& remainder) {
    if (rhs == 0) {
      return false;
    }
    if (lhs == NumericLimits<hugeint_t>::Minimum() && rhs == -1) {
      return false;
    }
    result = DivMod(lhs, rhs, remainder);
    return true;
  }

  static hugeint_t Divide(hugeint_t lhs, hugeint_t rhs) {
    // No division by zero
    if (rhs == 0) {
      ThrowOutOfRange("Division of HUGEINT by zero: %s / %s", lhs, rhs);
    }

    // division only has one reason to overflow: MINIMUM / -1
    if (lhs == NumericLimits<hugeint_t>::Minimum() && rhs == -1) {
      ThrowOutOfRange("Overflow in HUGEINT division: %s / %s", lhs, rhs);
    }
    return lhs / rhs;
  }

  static hugeint_t Modulo(hugeint_t lhs, hugeint_t rhs) {
    // No division by zero
    if (rhs == 0) {
      ThrowOutOfRange("Modulo of HUGEINT by zero: %s %% %s", lhs, rhs);
    }

    // division only has one reason to overflow: MINIMUM / -1
    if (lhs == NumericLimits<hugeint_t>::Minimum() && rhs == -1) {
      ThrowOutOfRange("Overflow in HUGEINT modulo: %s %% %s", lhs, rhs);
    }
    return lhs % rhs;
  }

  static bool TryAddInPlace(hugeint_t& lhs, hugeint_t rhs) {
    __int128 sum;
    if (__builtin_add_overflow(static_cast<__int128>(lhs.ToInt128()),
                               static_cast<__int128>(rhs.ToInt128()), &sum)) {
      return false;
    }
    lhs = hugeint_t::FromInt128(absl::int128(sum));
    return true;
  }

  static hugeint_t Add(hugeint_t lhs, hugeint_t rhs) {
    if (!TryAddInPlace(lhs, rhs)) {
      ThrowOutOfRange("Overflow in HUGEINT addition: %s + %s", lhs, rhs);
    }
    return lhs;
  }

  static bool TrySubtractInPlace(hugeint_t& lhs, hugeint_t rhs) {
    __int128 difference;
    if (__builtin_sub_overflow(static_cast<__int128>(lhs.ToInt128()),
                               static_cast<__int128>(rhs.ToInt128()),
                               &difference)) {
      return false;
    }
    lhs = hugeint_t::FromInt128(absl::int128(difference));
    return true;
  }

  static hugeint_t Subtract(hugeint_t lhs, hugeint_t rhs) {
    if (!TrySubtractInPlace(lhs, rhs)) {
      ThrowOutOfRange("Underflow in HUGEINT subtraction: %s - %s", lhs, rhs);
    }
    return lhs;
  }

  // DivMod -> returns the result of the division (lhs / rhs), and fills up the
  // remainder
  static hugeint_t DivMod(hugeint_t lhs, hugeint_t rhs, hugeint_t& remainder) {
    return hugeint_t::DivMod(lhs, rhs, remainder);
  }
  // DivMod but lhs MUST be positive, and rhs is a uint64_t
  static hugeint_t DivModPositive(hugeint_t lhs, uint64_t rhs,
                                  uint64_t& remainder) {
    D_ASSERT(lhs.upper >= 0);
    if (rhs == 0) {
      remainder = 0;
      return hugeint_t(0);
    }
    absl::uint128 rest;
    const auto quotient = uhugeint_t::DivModUint128(lhs.ToUint128(), rhs, rest);
    remainder = absl::Uint128Low64(rest);
    return hugeint_t::FromUint128(quotient);
  }

  static hugeint_t Abs(hugeint_t n) {
    if (n < 0) {
      return Negate(n);
    }
    return n;
  }
};

template<typename T = int64_t>
struct HugeintHalves {
  T upper = 0;
  uint64_t lower = 0;

  void Add(T value) {
    upper += value >> 32;
    lower += static_cast<uint32_t>(value);
  }

  hugeint_t Total() const {
    const uint64_t low = (static_cast<uint64_t>(upper) << 32) + lower;
    return hugeint_t(static_cast<int64_t>(upper >> 32) + (low < lower), low);
  }
};

}  // namespace duckdb
