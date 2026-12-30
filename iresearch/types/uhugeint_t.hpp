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

#include <absl/numeric/int128.h>
#include <stdint.h>

#include <bit>
#include <compare>
#include <limits>
#include <string>
#include <type_traits>

#include "iresearch/utils/compiler.hpp"

namespace duckdb {

// The two types convert to each other
struct hugeint_t;   // NOLINT
struct uhugeint_t;  // NOLINT

template<typename T>
concept Int128 = std::is_same_v<T, hugeint_t> || std::is_same_v<T, uhugeint_t>;

//! The operators that don't depend on the sign. They are no members of a base
//! class: loops over a struct with a base class aren't vectorized
template<Int128 T>
T operator+(const T& lhs, const std::type_identity_t<T>& rhs) {
  unsigned long long carry;
  const auto low = __builtin_addcll(lhs.lower, rhs.lower, 0, &carry);
  const auto high =
    __builtin_addcll(static_cast<uint64_t>(lhs.upper),
                     static_cast<uint64_t>(rhs.upper), carry, &carry);
  return T(static_cast<decltype(T::upper)>(high), low);
}
template<Int128 T>
T operator*(const T& lhs, const std::type_identity_t<T>& rhs) {
  return T::FromUint128(lhs.ToUint128() * rhs.ToUint128());
}
template<Int128 T>
T operator&(const T& lhs, const std::type_identity_t<T>& rhs) {
  return T(lhs.upper & rhs.upper, lhs.lower & rhs.lower);
}
template<Int128 T>
T operator|(const T& lhs, const std::type_identity_t<T>& rhs) {
  return T(lhs.upper | rhs.upper, lhs.lower | rhs.lower);
}
template<Int128 T>
T operator^(const T& lhs, const std::type_identity_t<T>& rhs) {
  return T(lhs.upper ^ rhs.upper, lhs.lower ^ rhs.lower);
}
template<Int128 T>
T operator~(const T& value) {
  return T(~value.upper, ~value.lower);
}

template<Int128 T>
T& operator+=(T& lhs, const auto& rhs) {
  return lhs = lhs + rhs;
}
template<Int128 T>
T& operator-=(T& lhs, const auto& rhs) {
  return lhs = lhs - rhs;
}
template<Int128 T>
T& operator*=(T& lhs, const auto& rhs) {
  return lhs = lhs * rhs;
}
template<Int128 T>
T& operator/=(T& lhs, const auto& rhs) {
  return lhs = lhs / rhs;
}
template<Int128 T>
T& operator%=(T& lhs, const auto& rhs) {
  return lhs = lhs % rhs;
}
template<Int128 T>
T& operator>>=(T& lhs, const auto& rhs) {
  return lhs = lhs >> rhs;
}
template<Int128 T>
T& operator<<=(T& lhs, const auto& rhs) {
  return lhs = lhs << rhs;
}
template<Int128 T>
T& operator&=(T& lhs, const auto& rhs) {
  return lhs = lhs & rhs;
}
template<Int128 T>
T& operator|=(T& lhs, const auto& rhs) {
  return lhs = lhs | rhs;
}
template<Int128 T>
T& operator^=(T& lhs, const auto& rhs) {
  return lhs = lhs ^ rhs;
}

struct uhugeint_t {  // NOLINT
 public:
  uint64_t lower;
  uint64_t upper;

 public:
  uhugeint_t() = default;
  constexpr uhugeint_t(
    uint64_t value)  // NOLINT: Allow implicit conversion from `uint64_t`
    : lower(value), upper(0) {}
  constexpr uhugeint_t(uint64_t upper, uint64_t lower)
    : lower(lower), upper(upper) {}
  constexpr uhugeint_t(const uhugeint_t& rhs) = default;
  constexpr uhugeint_t(uhugeint_t&& rhs) = default;
  uhugeint_t& operator=(const uhugeint_t& rhs) = default;
  uhugeint_t& operator=(uhugeint_t&& rhs) = default;

  static constexpr uhugeint_t FromUint128(absl::uint128 value) {
    return uhugeint_t(absl::Uint128High64(value), absl::Uint128Low64(value));
  }
  constexpr absl::uint128 ToUint128() const {
    return absl::MakeUint128(upper, lower);
  }

  static uhugeint_t DivMod(uhugeint_t lhs, uhugeint_t rhs,
                           uhugeint_t& remainder) {
    absl::uint128 rest;
    const auto quotient = DivModUint128(lhs.ToUint128(), rhs.ToUint128(), rest);
    remainder = FromUint128(rest);
    return FromUint128(quotient);
  }

  //! A division by zero gives zero and leaves the dividend as the remainder
  IRS_FORCE_INLINE static absl::uint128 DivModUint128(
    absl::uint128 dividend, absl::uint128 divisor, absl::uint128& remainder) {
    if (absl::Uint128High64(divisor) != 0) {
      const auto quotient = WideQuotient(dividend, divisor);
      remainder = dividend - absl::uint128(quotient) * divisor;
      return quotient;
    }
    const auto by = absl::Uint128Low64(divisor);
    if (by == 0) [[unlikely]] {
      remainder = dividend;
      return 0;
    }
    auto high = absl::Uint128High64(dividend);
    const auto low = absl::Uint128Low64(dividend);
    if (high == 0) {
      remainder = low % by;
      return low / by;
    }
    uint64_t quotient_high = 0;
    if (high >= by) {
      quotient_high = high / by;
      high %= by;
    }
    uint64_t rest;
    const auto quotient_low = Divide128By64(high, low, by, rest);
    remainder = rest;
    return absl::MakeUint128(quotient_high, quotient_low);
  }

  //! The nearest number, rounded once
  template<typename T>
  static T ToFloat(absl::uint128 value) {
    const auto high = absl::Uint128High64(value);
    if (high == 0) {
      return static_cast<T>(absl::Uint128Low64(value));
    }
    if constexpr (std::numeric_limits<T>::digits >= 64) {
      return static_cast<T>(high) * T{0x1p64} +
             static_cast<T>(absl::Uint128Low64(value));
    }
    const auto shift = std::countl_zero(high);
    const auto scaled = value << shift;
    const auto top =
      absl::Uint128High64(scaled) | (absl::Uint128Low64(scaled) != 0);
    const auto scale = std::bit_cast<double>(uint64_t(1023 + 64 - shift) << 52);
    return static_cast<T>(top) * static_cast<T>(scale);
  }
  //! Drops the fraction of a number of at least 0 and less than 2^128
  static absl::uint128 FromFloat(double value) {
    if (value < 0x1p63) {
      return static_cast<uint64_t>(static_cast<int64_t>(value));
    }
    const auto bits = std::bit_cast<uint64_t>(value);
    const auto digits = (bits & ((uint64_t{1} << 52) - 1)) | uint64_t{1} << 52;
    return absl::uint128(digits) << ((bits >> 52) - 1075);
  }

  std::string ToString() const;

  template<typename Sink>
  friend void AbslStringify(Sink& sink, const uhugeint_t& value) {
    sink.Append(value.ToString());
  }

  // comparison operators
  bool operator==(const uhugeint_t& rhs) const {
    return ToUint128() == rhs.ToUint128();
  }
  auto operator<=>(const uhugeint_t& rhs) const {
    return ToUint128() <=> rhs.ToUint128();
  }

  // arithmetic operators
  uhugeint_t operator-(const uhugeint_t& rhs) const {
    return uhugeint_t(upper - rhs.upper - (lower < rhs.lower),
                      lower - rhs.lower);
  }
  uhugeint_t operator/(const uhugeint_t& rhs) const {
    if ((upper | rhs.upper) == 0 && rhs.lower != 0) {
      return lower / rhs.lower;
    }
    return FromUint128(Quotient(ToUint128(), rhs.ToUint128()));
  }
  uhugeint_t operator%(const uhugeint_t& rhs) const {
    if ((upper | rhs.upper) == 0 && rhs.lower != 0) {
      return lower % rhs.lower;
    }
    return FromUint128(Remainder(ToUint128(), rhs.ToUint128()));
  }
  uhugeint_t operator-() const {
    return uhugeint_t(uint64_t(0) - upper - (lower != 0), uint64_t(0) - lower);
  }

  // bitwise operators
  uhugeint_t operator>>(const uhugeint_t& rhs) const {
    if ((rhs.upper | (rhs.lower >> 7)) != 0) {
      return uhugeint_t(0);
    }
    const auto shift = rhs.lower;
    const auto high = upper >> (shift & 63);
    const auto low = (lower >> (shift & 63)) | (upper << 1 << (~shift & 63));
    return shift & 64 ? uhugeint_t(0, high) : uhugeint_t(high, low);
  }
  uhugeint_t operator<<(const uhugeint_t& rhs) const {
    if ((rhs.upper | (rhs.lower >> 7)) != 0) {
      return uhugeint_t(0);
    }
    const auto shift = rhs.lower;
    const auto low = lower << (shift & 63);
    const auto high = (upper << (shift & 63)) | (lower >> 1 >> (~shift & 63));
    return shift & 64 ? uhugeint_t(low, 0) : uhugeint_t(high, low);
  }
  //! Doesn't check for overflow
  template<typename T>
    requires(std::is_integral_v<T> && !std::is_same_v<T, bool>)
  explicit operator T() const {
    return static_cast<T>(lower);
  }
  explicit operator bool() const { return (upper | lower) != 0; }
  operator hugeint_t()
    const;  // NOLINT: Allow implicit conversion from `uhugeint_t`

 private:
  IRS_NO_INLINE static absl::uint128 Quotient(absl::uint128 dividend,
                                              absl::uint128 divisor) {
    absl::uint128 remainder;
    return DivModUint128(dividend, divisor, remainder);
  }
  IRS_NO_INLINE static absl::uint128 Remainder(absl::uint128 dividend,
                                               absl::uint128 divisor) {
    absl::uint128 remainder;
    DivModUint128(dividend, divisor, remainder);
    return remainder;
  }
  //! For a divisor of more than 64 bits: its highest 64 bits give the quotient
  //! or one more
  IRS_FORCE_INLINE static uint64_t WideQuotient(absl::uint128 dividend,
                                                absl::uint128 divisor) {
    const auto shift = std::countl_zero(absl::Uint128High64(divisor));
    const auto scaled = divisor << shift;
    const auto high = absl::Uint128High64(dividend) >> 1 >> (63 - shift);
    const auto rest = dividend << shift;
    uint64_t rest_high;
    const auto quotient = Divide128By64(high, absl::Uint128High64(rest),
                                        absl::Uint128High64(scaled), rest_high);
    const auto product = absl::uint128(quotient) * absl::Uint128Low64(scaled);
    return quotient -
           (product > absl::MakeUint128(rest_high, absl::Uint128Low64(rest)));
  }
  static uint64_t Divide128By64(uint64_t high, uint64_t low, uint64_t divisor,
                                uint64_t& remainder) {
#if defined(__x86_64__)
    uint64_t quotient;
    __asm__("divq %[divisor]"
            : "=a"(quotient), "=d"(remainder)
            : [divisor] "r"(divisor), "a"(low), "d"(high));
    return quotient;
#else
    const auto quotient =
      absl::Uint128Low64(absl::MakeUint128(high, low) / divisor);
    remainder = low - quotient * divisor;
    return quotient;
#endif
  }
};

}  // namespace duckdb
namespace std {

template<>
struct hash<duckdb::uhugeint_t> {
  size_t operator()(const duckdb::uhugeint_t& val) const {
    using std::hash;
    return hash<uint64_t>{}(val.upper) ^ hash<uint64_t>{}(val.lower);
  }
};

}  // namespace std
