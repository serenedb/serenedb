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
#include <concepts>
#include <string>

#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct hugeint_t {  // NOLINT: use numeric casing
 public:
  uint64_t lower;
  int64_t upper;

 public:
  hugeint_t() = default;
  constexpr hugeint_t(
    int64_t value)  // NOLINT: Allow implicit conversion from `int64_t`
    : lower(static_cast<uint64_t>(value)), upper(value < 0 ? -1 : 0) {}
  template<std::same_as<uint64_t> T>
  constexpr hugeint_t(T value) : lower(value), upper(0) {}
  constexpr hugeint_t(int64_t upper, uint64_t lower)
    : lower(lower), upper(upper) {}
  constexpr hugeint_t(const hugeint_t& rhs) = default;
  constexpr hugeint_t(hugeint_t&& rhs) = default;
  hugeint_t& operator=(const hugeint_t& rhs) = default;
  hugeint_t& operator=(hugeint_t&& rhs) = default;

  static constexpr hugeint_t FromInt128(absl::int128 value) {
    return hugeint_t(absl::Int128High64(value), absl::Int128Low64(value));
  }
  static constexpr hugeint_t FromUint128(absl::uint128 value) {
    return hugeint_t(static_cast<int64_t>(absl::Uint128High64(value)),
                     absl::Uint128Low64(value));
  }
  constexpr absl::int128 ToInt128() const {
    return absl::MakeInt128(upper, lower);
  }
  constexpr absl::uint128 ToUint128() const {
    return absl::MakeUint128(static_cast<uint64_t>(upper), lower);
  }

  static hugeint_t DivMod(hugeint_t lhs, hugeint_t rhs, hugeint_t& remainder) {
    if (DividesInt64(lhs, rhs)) {
      const auto left = static_cast<int64_t>(lhs.lower);
      const auto right = static_cast<int64_t>(rhs.lower);
      remainder = hugeint_t(left % right);
      return hugeint_t(left / right);
    }
    absl::uint128 rest;
    const auto quotient = DivModUint128(lhs, rhs, rest);
    remainder = FromUint128(rest);
    return FromUint128(quotient);
  }

  std::string ToString() const;

  template<typename Sink>
  friend void AbslStringify(Sink& sink, const hugeint_t& value) {
    sink.Append(value.ToString());
  }

  // comparison operators
  bool operator==(const hugeint_t& rhs) const {
    return ToUint128() == rhs.ToUint128();
  }
  auto operator<=>(const hugeint_t& rhs) const {
    return ToInt128() <=> rhs.ToInt128();
  }

  // arithmetic operators
  hugeint_t operator-(const hugeint_t& rhs) const {
    const auto low = lower - rhs.lower;
    const auto high = static_cast<uint64_t>(upper) -
                      static_cast<uint64_t>(rhs.upper) - (lower < rhs.lower);
    return hugeint_t(static_cast<int64_t>(high), low);
  }
  hugeint_t operator/(const hugeint_t& rhs) const {
    if (DividesInt64(*this, rhs)) {
      return hugeint_t(static_cast<int64_t>(lower) /
                       static_cast<int64_t>(rhs.lower));
    }
    return FromUint128(Quotient(*this, rhs));
  }
  hugeint_t operator%(const hugeint_t& rhs) const {
    if (DividesInt64(*this, rhs)) {
      return hugeint_t(static_cast<int64_t>(lower) %
                       static_cast<int64_t>(rhs.lower));
    }
    return FromUint128(Remainder(*this, rhs));
  }
  hugeint_t operator-() const {
    const auto low = uint64_t(0) - lower;
    const auto high = uint64_t(0) - static_cast<uint64_t>(upper) - (lower != 0);
    return hugeint_t(static_cast<int64_t>(high), low);
  }

  // bitwise operators
  hugeint_t operator>>(const hugeint_t& rhs) const {
    const auto shift = rhs.lower;
    const auto keep = uint64_t(0) - uint64_t((static_cast<uint64_t>(rhs.upper) |
                                              (shift >> 7)) == 0);
    const auto high = static_cast<uint64_t>(upper >> (shift & 63));
    const auto low = (lower >> (shift & 63)) |
                     (static_cast<uint64_t>(upper) << 1 << (~shift & 63));
    const auto top = shift & 64 ? static_cast<uint64_t>(upper >> 63) : high;
    return hugeint_t(static_cast<int64_t>(top & keep),
                     (shift & 64 ? high : low) & keep);
  }
  hugeint_t operator<<(const hugeint_t& rhs) const {
    const auto shift = rhs.lower;
    const auto keep =
      uint64_t(0) -
      uint64_t(((static_cast<uint64_t>(rhs.upper) | (shift >> 7)) == 0) &
               (upper >= 0));
    const auto low = lower << (shift & 63);
    const auto high = (static_cast<uint64_t>(upper) << (shift & 63)) |
                      (lower >> 1 >> (~shift & 63));
    const auto top =
      (shift & 64 ? low : high) &
      (std::numeric_limits<int64_t>::max() | (uint64_t(shift == 64) << 63));
    return hugeint_t(static_cast<int64_t>(top & keep),
                     shift & 64 ? 0 : low & keep);
  }
  //! Doesn't check for overflow
  template<typename T>
    requires(std::is_integral_v<T> && !std::is_same_v<T, bool>)
  explicit operator T() const {
    return static_cast<T>(lower);
  }
  explicit operator bool() const { return (upper | lower) != 0; }
  explicit operator uhugeint_t() const;

  //! All bits of `sign` are set, or none
  static constexpr absl::uint128 NegateIf(absl::uint128 value,
                                          absl::uint128 sign) {
    return (value + sign) ^ sign;
  }
  constexpr absl::uint128 Magnitude() const {
    return NegateIf(ToUint128(), SignMask());
  }
  constexpr bool FitsInt64() const {
    return upper == (static_cast<int64_t>(lower) >> 63);
  }

 private:
  //! The instruction fails for a divisor of 0 and can fail for one of -1
  static constexpr bool DividesInt64(const hugeint_t& lhs,
                                     const hugeint_t& rhs) {
    return lhs.FitsInt64() && rhs.FitsInt64() && rhs.lower + 1 > 1;
  }
  IRS_FORCE_INLINE static absl::uint128 DivModUint128(
    hugeint_t lhs, hugeint_t rhs, absl::uint128& remainder) {
    const auto lhs_sign = lhs.SignMask();
    const auto rhs_sign = rhs.SignMask();
    absl::uint128 rest;
    const auto quotient =
      uhugeint_t::DivModUint128(NegateIf(lhs.ToUint128(), lhs_sign),
                                NegateIf(rhs.ToUint128(), rhs_sign), rest);
    remainder = NegateIf(rest, lhs_sign);
    return NegateIf(quotient, lhs_sign ^ rhs_sign);
  }
  IRS_NO_INLINE static absl::uint128 Quotient(hugeint_t lhs, hugeint_t rhs) {
    absl::uint128 remainder;
    return DivModUint128(lhs, rhs, remainder);
  }
  IRS_NO_INLINE static absl::uint128 Remainder(hugeint_t lhs, hugeint_t rhs) {
    absl::uint128 remainder;
    DivModUint128(lhs, rhs, remainder);
    return remainder;
  }
  //! All bits are set for a negative number
  constexpr absl::uint128 SignMask() const {
    const auto sign = static_cast<uint64_t>(upper >> 63);
    return absl::MakeUint128(sign, sign);
  }
};

}  // namespace duckdb
namespace std {

template<>
struct hash<duckdb::hugeint_t> {
  size_t operator()(const duckdb::hugeint_t& val) const {
    using std::hash;
    return hash<int64_t>{}(val.upper) ^ hash<uint64_t>{}(val.lower);
  }
};

}  // namespace std
