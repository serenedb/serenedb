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
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/compiler.hpp"

namespace duckdb {

//! The Hugeint class contains static operations for the INT128 type
class Hugeint {
 public:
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
      if (input.FitsInt64()) {
        result = static_cast<T>(static_cast<int64_t>(input.lower));
      } else {
        const auto size = uhugeint_t::ToFloat<T>(input.Magnitude());
        result = input.upper < 0 ? -size : size;
      }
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
      const auto size = std::abs(value);
      if (size < T{0x1p63}) {
        result = hugeint_t(static_cast<int64_t>(value));
      } else if (size < T{0x1p127} || value == -T{0x1p127}) {
        const auto magnitude = uhugeint_t::FromFloat(size);
        result = hugeint_t::FromUint128(value < 0 ? -magnitude : magnitude);
      } else {
        return false;
      }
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
      ThrowConvertOutOfRange(double(value), GetTypeId<T>());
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

  [[noreturn, gnu::noinline]] static void ThrowConvertOutOfRange(
    double value, PhysicalType source);
  [[noreturn, gnu::noinline]] static void ThrowNegateOutOfRange();
  [[noreturn, gnu::noinline]] static void ThrowOutOfRange(std::string_view what,
                                                          hugeint_t lhs,
                                                          std::string_view op,
                                                          hugeint_t rhs);

  static hugeint_t Negate(hugeint_t input) {
    if (!TryNegate(input, input)) {
      ThrowNegateOutOfRange();
    }
    return input;
  }

  static bool TryMultiply(hugeint_t lhs, hugeint_t rhs, hugeint_t& result) {
    if (lhs.FitsInt64()) {
      std::swap(lhs, rhs);
    }
    const auto factor = static_cast<int64_t>(rhs.lower);
    if (lhs.FitsInt64()) [[likely]] {
      result = hugeint_t::FromInt128(
        absl::int128(static_cast<int64_t>(lhs.lower)) * factor);
      return true;
    }
    if (!rhs.FitsInt64()) [[unlikely]] {
      return TryMultiplyWide(lhs, rhs, result);
    }
    const auto low = absl::uint128(lhs.lower) * rhs.lower;
    const auto high = absl::int128(lhs.upper) * factor +
                      absl::int128(absl::Uint128High64(low)) -
                      absl::int128(lhs.lower & (factor >> 63));
    result = hugeint_t(static_cast<int64_t>(high), absl::Uint128Low64(low));
    return high == static_cast<int64_t>(high);
  }

  static hugeint_t Multiply(hugeint_t lhs, hugeint_t rhs) {
    hugeint_t result;
    if (!TryMultiply(lhs, rhs, result)) {
      ThrowOutOfRange("Overflow in HUGEINT multiplication", lhs, "*", rhs);
    }
    return result;
  }

  static bool TryAddInPlace(hugeint_t& lhs, hugeint_t rhs) {
    __int128 sum;
    const bool overflow =
      __builtin_add_overflow(static_cast<__int128>(lhs.ToInt128()),
                             static_cast<__int128>(rhs.ToInt128()), &sum);
    lhs = hugeint_t::FromInt128(absl::int128(sum));
    return !overflow;
  }

  static hugeint_t Add(hugeint_t lhs, hugeint_t rhs) {
    auto result = lhs;
    if (!TryAddInPlace(result, rhs)) {
      ThrowOutOfRange("Overflow in HUGEINT addition", lhs, "+", rhs);
    }
    return result;
  }

  static bool TrySubtractInPlace(hugeint_t& lhs, hugeint_t rhs) {
    __int128 difference;
    const bool overflow = __builtin_sub_overflow(
      static_cast<__int128>(lhs.ToInt128()),
      static_cast<__int128>(rhs.ToInt128()), &difference);
    lhs = hugeint_t::FromInt128(absl::int128(difference));
    return !overflow;
  }

  static hugeint_t Abs(hugeint_t n) {
    if (n < 0) {
      return Negate(n);
    }
    return n;
  }

 private:
  IRS_NO_INLINE static bool TryMultiplyWide(hugeint_t lhs, hugeint_t rhs,
                                            hugeint_t& result) {
    __int128 product;
    const bool overflow =
      __builtin_mul_overflow(static_cast<__int128>(lhs.ToInt128()),
                             static_cast<__int128>(rhs.ToInt128()), &product);
    result = hugeint_t::FromInt128(absl::int128(product));
    return !overflow;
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
