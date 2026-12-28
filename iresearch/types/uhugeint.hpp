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

#include <type_traits>
#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

//! The uhugeint class contains static operations for the UINT128 type
class Uhugeint {
 public:
  //! Convert a uhugeint object to a string
  static std::string ToString(uhugeint_t input);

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
      result =
        static_cast<T>(static_cast<unsigned __int128>(input.ToUint128()));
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
      result = uhugeint_t::FromUint128(static_cast<unsigned __int128>(value));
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
      throw OutOfRangeException(double(value), GetTypeId<T>(),
                                GetTypeId<uhugeint_t>());
    }  // LCOV_EXCL_STOP
    return result;
  }

  static bool TryNegate(uhugeint_t input, uhugeint_t& result) {
    result = -input;
    return true;
  }

  // "The negative of an unsigned quantity is computed by subtracting its value
  // from 2^n, where n is the number of bits in the promoted operand."
  static void NegateInPlace(uhugeint_t& input) {
    if (!TryNegate(input, input)) {
      throw OutOfRangeException("UHUGEINT is out of range");
    }
  }
  [[noreturn, gnu::noinline]] static void ThrowOutOfRange(const char* format,
                                                          uhugeint_t lhs,
                                                          uhugeint_t rhs);

  static uhugeint_t Negate(uhugeint_t input) {
    NegateInPlace(input);
    return input;
  }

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

  static uhugeint_t Multiply(uhugeint_t lhs, uhugeint_t rhs) {
    uhugeint_t result;
    if (!TryMultiply(lhs, rhs, result)) {
      ThrowOutOfRange("Overflow in UHUGEINT multiplication: %s * %s", lhs, rhs);
    }
    return result;
  }

  static bool TryDivMod(uhugeint_t lhs, uhugeint_t rhs, uhugeint_t& result,
                        uhugeint_t& remainder) {
    if (rhs == 0) {
      return false;
    }
    result = DivMod(lhs, rhs, remainder);
    return true;
  }

  static uhugeint_t Divide(uhugeint_t lhs, uhugeint_t rhs) {
    // division between two same-size unsigned integers can only go wrong with
    // division by zero
    if (rhs == 0) {
      ThrowOutOfRange("Division of UHUGEINT by zero: %s / %s", lhs, rhs);
    }
    return lhs / rhs;
  }

  static uhugeint_t Modulo(uhugeint_t lhs, uhugeint_t rhs) {
    if (rhs == 0) {
      ThrowOutOfRange("Modulo of UHUGEINT by zero: %s %% %s", lhs, rhs);
    }
    return lhs % rhs;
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
      ThrowOutOfRange("Overflow in UHUGEINT addition: %s + %s", lhs, rhs);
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
      ThrowOutOfRange("Underflow in UHUGEINT subtraction: %s - %s", lhs, rhs);
    }
    return result;
  }

  // DivMod -> returns the result of the division (lhs / rhs), and fills up the
  // remainder
  static uhugeint_t DivMod(uhugeint_t lhs, uhugeint_t rhs,
                           uhugeint_t& remainder) {
    return uhugeint_t::DivMod(lhs, rhs, remainder);
  }
};

}  // namespace duckdb
