////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/numeric/int128.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <type_traits>
#include <variant>

#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace duckdb {

template<typename T>
using Ordered =
  std::conditional_t<std::is_integral_v<T>, uint64_t, absl::uint128>;

template<typename T>
constexpr Ordered<T> ToUnsigned(const T value) {
  if constexpr (std::is_integral_v<T>) {
    return static_cast<uint64_t>(value);
  } else if constexpr (std::is_same_v<T, absl::uint128>) {
    return value;
  } else {
    return value.ToUint128();
  }
}

template<typename T>
constexpr Ordered<T> Distance(const T left, const T right) {
  const auto distance = ToUnsigned(right) - ToUnsigned(left);
  return __builtin_unpredictable(left < right) ? distance : -distance;
}

struct Ratio {
  absl::uint128 numerator = 0;
  absl::uint128 denominator = 1;
};

struct Estimate {
  double value;
  double error;
};

struct Fraction {
  std::variant<Ratio, Estimate> magnitude;
  bool negative = false;
};

inline double ToDouble(const Ratio& ratio) {
  const auto& [numerator, denominator] = ratio;
  if (absl::Uint128High64(numerator | denominator) == 0) {
    return static_cast<double>(absl::Uint128Low64(numerator)) /
           static_cast<double>(absl::Uint128Low64(denominator));
  }
  return Uhugeint::Cast<double>(uhugeint_t::FromUint128(numerator)) /
         Uhugeint::Cast<double>(uhugeint_t::FromUint128(denominator));
}

struct FixedPoint {
  uint64_t whole;
  absl::uint128 rest;
};

IRS_FORCE_INLINE constexpr FixedPoint Multiply(const uint64_t count,
                                               const absl::uint128 scaled) {
  const absl::uint128 wide = count;
  const auto low = wide * absl::Uint128Low64(scaled);
  const auto high =
    wide * absl::Uint128High64(scaled) + absl::Uint128High64(low);
  return {
    .whole = absl::Uint128High64(high),
    .rest =
      absl::MakeUint128(absl::Uint128Low64(high), absl::Uint128Low64(low)),
  };
}

struct ProperFraction {
  bool operator==(const ProperFraction&) const = default;

  uint64_t numerator = 0;
  uint64_t denominator = 1;
  absl::uint128 scaled = 0;
  uint64_t margin = std::numeric_limits<int64_t>::max();
};

struct MixedNumber {
  bool operator==(const MixedNumber&) const = default;

  uint64_t whole = 0;
  ProperFraction rest;
};

struct Share {
  bool operator==(const Share&) const = default;

  double part;
  bool from_end;
  uint64_t most_count = std::numeric_limits<uint64_t>::max();
  uint64_t least_rows = std::numeric_limits<uint64_t>::max();
  uint64_t surplus = 0;
  MixedNumber ratio;
};

Share FindShare(double part, bool from_end);

IRS_FORCE_INLINE constexpr MixedNumber Multiply(
  const uint64_t count, const ProperFraction& fraction) {
  const auto [whole, rest] = Multiply(count, fraction.scaled);
  return {
    .whole = whole,
    .rest =
      {
        .numerator = count * fraction.numerator - whole * fraction.denominator,
        .denominator = fraction.denominator,
        .scaled = rest,
        .margin = fraction.margin,
      },
  };
}

MixedNumber MultiplyMany(uint64_t count, const Share& share);

IRS_FORCE_INLINE inline MixedNumber Multiply(const uint64_t count,
                                             const Share& share) {
  auto product = Multiply(count, share.ratio.rest);
  product.whole += count * share.ratio.whole;
  if (count > share.most_count) [[unlikely]] {
    product = MultiplyMany(count, share);
  }
  return product;
}

struct FloatingFraction {
  explicit FloatingFraction(const ProperFraction& fraction)
    : from_end(fraction.numerator > fraction.denominator / 2),
      share(static_cast<double>(static_cast<int64_t>(
              fraction.numerator - (from_end ? fraction.denominator : 0))) /
            static_cast<double>(static_cast<int64_t>(fraction.denominator))) {}

  explicit FloatingFraction(const Fraction& fraction) {
    const auto* ratio = std::get_if<Ratio>(&fraction.magnitude);
    if (!ratio) {
      const auto value = std::get<Estimate>(fraction.magnitude).value;
      const auto position = fraction.negative ? -value : value;
      from_end = position > 0.5;
      share = position - from_end;
      return;
    }
    const auto& [numerator, denominator] = *ratio;
    from_end = !fraction.negative && numerator > denominator / 2;
    const auto length = ToDouble(Ratio{
      from_end ? Distance(numerator, denominator) : numerator, denominator});
    const bool backwards =
      fraction.negative || (from_end && numerator < denominator);
    share = backwards ? -length : length;
  }

  bool from_end;
  double share;
};

template<typename T>
inline constexpr Ordered<T> kOrderedZero =
  std::is_unsigned_v<T> || std::is_same_v<T, uhugeint_t>
    ? Ordered<T>{0}
    : Ordered<T>{1} << (8 * sizeof(Ordered<T>) - 1);

template<typename T>
constexpr T FromUnsigned(const absl::uint128 value) {
  if constexpr (std::is_integral_v<T>) {
    return static_cast<T>(absl::Uint128Low64(value));
  } else {
    return T::FromUint128(value);
  }
}

template<typename T>
constexpr Ordered<T> ToOrdered(const T value) {
  return kOrderedZero<T> + ToUnsigned(value);
}

template<typename T>
constexpr T FromOrdered(const absl::uint128 ordered) {
  return FromUnsigned<T>(ordered - kOrderedZero<T>);
}

struct OrderedRange {
  absl::uint128 min;
  absl::uint128 zero;
  absl::uint128 max;
};

template<typename T>
inline constexpr OrderedRange kWholeRange{
  .min = 0,
  .zero = kOrderedZero<T>,
  .max = ~Ordered<T>{0},
};

enum class InterpolationRounding : uint8_t {
  TowardsZero,
  NearestTieAwayFromZero,
  NearestTieToEvenOffset,
};

struct Remainder {
  static constexpr uint64_t kScaledHalf = uint64_t{1} << 63;

  template<typename T>
  constexpr Remainder(const T rest, const T missing)
    : inexact(rest != 0), half(rest == missing), above_half(rest > missing) {}

  constexpr Remainder(const uint64_t scaled, const ProperFraction& fraction)
    : inexact(scaled >= fraction.margin),
      half(scaled - kScaledHalf < fraction.margin),
      above_half(scaled >= kScaledHalf + fraction.margin) {}

  bool inexact;
  bool half;
  bool above_half;
};

constexpr bool RoundsUp(const Remainder& remainder, const bool before_zero,
                        const bool odd, const InterpolationRounding rounding) {
  switch (rounding) {
    case InterpolationRounding::TowardsZero:
      return remainder.inexact && before_zero;
    case InterpolationRounding::NearestTieAwayFromZero:
      return remainder.above_half || (remainder.half && !before_zero);
    case InterpolationRounding::NearestTieToEvenOffset:
      return remainder.above_half || (remainder.half && odd);
  }
}

std::optional<absl::uint128> InterpolateOrdered(const OrderedRange& range,
                                                absl::uint128 from,
                                                const Fraction& fraction,
                                                absl::uint128 to,
                                                InterpolationRounding rounding);

template<typename T>
IRS_FORCE_INLINE T InterpolateBetween(const T from,
                                      const ProperFraction& fraction,
                                      const T to,
                                      const InterpolationRounding rounding) {
  SDB_ASSERT(!(to < from));
  const auto start = ToUnsigned(from);
  const absl::uint128 distance = ToUnsigned(to) - start;
  if (absl::Uint128High64(distance) != 0) [[unlikely]] {
    const Ratio ratio{fraction.numerator, fraction.denominator};
    return FromOrdered<T>(*InterpolateOrdered(kWholeRange<T>, ToOrdered(from),
                                              {.magnitude = ratio},
                                              ToOrdered(to), rounding));
  }
  const auto [offset, rest] =
    Multiply(absl::Uint128Low64(distance), fraction.scaled);
  const auto below = start + offset;
  return FromUnsigned<T>(below + RoundsUp({absl::Uint128High64(rest), fraction},
                                          FromUnsigned<T>(below) < T(0),
                                          offset % 2 != 0, rounding));
}

template<typename T>
IRS_FORCE_INLINE T Interpolate(const T from, const ProperFraction& fraction,
                               const T to) {
  return InterpolateBetween(from, fraction, to,
                            InterpolationRounding::TowardsZero);
}

IRS_FORCE_INLINE inline dtime_t Interpolate(const dtime_t from,
                                            const ProperFraction& fraction,
                                            const dtime_t to) {
  return dtime_t(
    InterpolateBetween(from.value, fraction, to.value,
                       InterpolationRounding::NearestTieAwayFromZero));
}

IRS_FORCE_INLINE inline dtime_tz_t Interpolate(const dtime_tz_t from,
                                               const ProperFraction& fraction,
                                               const dtime_tz_t to) {
  if (from == to) {
    return from;
  }
  return Time::FromUTCMicros(
    InterpolateBetween(from.utc_micros(), fraction, to.utc_micros(),
                       InterpolationRounding::NearestTieAwayFromZero));
}

[[noreturn]] IRS_NO_INLINE void ThrowOppositeInfinities();

IRS_FORCE_INLINE inline timestamp_t Interpolate(const timestamp_t from,
                                                const ProperFraction& fraction,
                                                const timestamp_t to) {
  const bool from_infinity = from == timestamp_t::ninfinity();
  const bool to_infinity = to == timestamp_t::infinity();
  if (from_infinity || to_infinity) [[unlikely]] {
    if (from_infinity && to_infinity) {
      ThrowOppositeInfinities();
    }
    return from_infinity ? from : to;
  }
  return timestamp_t(
    InterpolateBetween(from.value, fraction, to.value,
                       InterpolationRounding::NearestTieAwayFromZero));
}

IRS_FORCE_INLINE inline interval_t Interpolate(const interval_t& from,
                                               const ProperFraction& fraction,
                                               const interval_t& to) {
  return Interval::FromMicro(InterpolateBetween(
    Interval::GetMicro(from), fraction, Interval::GetMicro(to),
    InterpolationRounding::NearestTieAwayFromZero));
}

template<typename T>
IRS_FORCE_INLINE T Interpolate(const T from, const FloatingFraction& fraction,
                               const T to) {
  const double start = from;
  const double end = to;
  const auto distance = end - start;
  const auto position = fraction.from_end + fraction.share;
  const auto weighted = start * (1 - position) + end * position;
  const auto nearer =
    (fraction.from_end ? end : start) + distance * fraction.share;
  const bool finite = std::abs(distance) <= std::numeric_limits<double>::max();
  const auto between = position == 0.5 || !finite ? weighted : nearer;
  return static_cast<T>(distance == 0 ? start : between);
}

template<typename T>
T Interpolate(const T from, const Fraction& fraction, const T to) {
  if constexpr (std::is_floating_point_v<T>) {
    return Interpolate(from, FloatingFraction(fraction), to);
  } else {
    const auto start = ToOrdered(from);
    const auto end = ToOrdered(to);
    const absl::uint128 distance = Distance(start, end);
    const auto* ratio = std::get_if<Ratio>(&fraction.magnitude);
    if (ratio && absl::Uint128High64(ratio->denominator | distance) == 0)
      [[likely]] {
      SDB_ASSERT(ratio->numerator <= ratio->denominator);
      const auto numerator = absl::Uint128Low64(ratio->numerator);
      const auto denominator = absl::Uint128Low64(ratio->denominator);
      const auto parts = end < start ? denominator - numerator : numerator;
      absl::uint128 rest;
      const auto offset = absl::Uint128Low64(
        uhugeint_t::DivModUint128(distance * parts, denominator, rest));
      const auto below = std::min(start, end) + offset;
      return FromOrdered<T>(below + (rest != 0 && below < kOrderedZero<T>));
    }
    return FromOrdered<T>(
      *InterpolateOrdered(kWholeRange<T>, start, fraction, end,
                          InterpolationRounding::TowardsZero));
  }
}

}  // namespace duckdb
