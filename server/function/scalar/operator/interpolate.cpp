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

#include "server/function/scalar/operator/interpolate.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr uint64_t kExactDoubles = uint64_t{1} << 53;
constexpr double kWholeSlack = 0x1p-20;
constexpr uint64_t kSimpleParts = uint64_t{1} << 17;
constexpr uint64_t kShortDecimalParts = 10'000'000;
constexpr uint64_t kConvergentParts = uint64_t{1} << 24;
constexpr uint64_t kBinaryParts = uint64_t{1} << 62;
constexpr double kPrecision = std::numeric_limits<double>::epsilon();
constexpr double kShortSlack = 0.5;
constexpr double kLongSlack = 4 * kPrecision;

struct Offset {
  absl::uint128 whole;
  Remainder remainder;
};

struct Product {
  absl::uint128 high;
  absl::uint128 low;
};

Product FindProduct(const absl::uint128 left, const absl::uint128 right) {
  const auto low = Multiply(absl::Uint128Low64(left), right);
  const auto high = Multiply(absl::Uint128High64(left), right);
  const auto middle = absl::uint128(absl::Uint128High64(low.rest)) +
                      absl::Uint128Low64(high.rest);
  return {
    .high = absl::MakeUint128(high.whole, absl::Uint128High64(high.rest)) +
            low.whole + absl::Uint128High64(middle),
    .low = absl::MakeUint128(absl::Uint128Low64(middle),
                             absl::Uint128Low64(low.rest)),
  };
}

absl::uint128 DivMod(const Product& dividend, const absl::uint128 divisor,
                     absl::uint128& rest) {
  SDB_ASSERT(dividend.high < divisor);
  if (absl::Uint128High64(divisor) == 0) {
    const auto high = uhugeint_t::DivModUint128(
      absl::MakeUint128(absl::Uint128Low64(dividend.high),
                        absl::Uint128High64(dividend.low)),
      divisor, rest);
    const auto low = uhugeint_t::DivModUint128(
      absl::MakeUint128(absl::Uint128Low64(rest),
                        absl::Uint128Low64(dividend.low)),
      divisor, rest);
    return absl::MakeUint128(absl::Uint128Low64(high), absl::Uint128Low64(low));
  }
  auto digits = dividend.low;
  rest = dividend.high;
  for (int bit = 0; bit < 128; ++bit) {
    const bool carry = absl::Uint128High64(rest) >> 63 != 0;
    rest = (rest << 1) | (absl::Uint128High64(digits) >> 63);
    const bool fits = carry || rest >= divisor;
    digits = (digits << 1) | absl::uint128(fits);
    rest -= fits ? divisor : 0;
  }
  return digits;
}

Ratio ToRatio(const double value) {
  int exponent;
  std::frexp(value, &exponent);
  const auto shift = std::clamp(53 - exponent, 0, 127);
  return {
    .numerator = uhugeint_t::FromFloat(std::ldexp(value, shift)),
    .denominator = absl::uint128(1) << shift,
  };
}

std::optional<Offset> Scale(const absl::uint128 distance, const Ratio& ratio) {
  absl::uint128 whole;
  absl::uint128 rest;
  if (std::bit_width(static_cast<unsigned __int128>(distance)) +
        std::bit_width(static_cast<unsigned __int128>(ratio.numerator)) <=
      128) {
    whole = uhugeint_t::DivModUint128(distance * ratio.numerator,
                                      ratio.denominator, rest);
  } else {
    const auto product = FindProduct(distance, ratio.numerator);
    if (product.high >= ratio.denominator) {
      return std::nullopt;
    }
    whole = DivMod(product, ratio.denominator, rest);
  }
  return Offset{whole, {rest, ratio.denominator - rest}};
}

std::optional<Offset> Scale(const absl::uint128 distance,
                            const Estimate& estimate) {
  if (distance == 0) {
    return Offset{0, {0, 1}};
  }
  if (!(estimate.value < 0x1p128)) {
    return std::nullopt;
  }
  const bool is_short = estimate.value == static_cast<float>(estimate.value);
  if (is_short && distance > kExactDoubles) {
    return Scale(distance, ToRatio(estimate.value));
  }
  const auto length = uhugeint_t::ToFloat<double>(distance);
  const auto scaled = length * estimate.value;
  if (scaled >= 0x1p128) {
    return std::nullopt;
  }
  const auto nearest = std::nearbyint(scaled);
  if (std::abs(scaled - nearest) <=
      std::max(kWholeSlack, length * estimate.error)) {
    return Offset{uhugeint_t::FromFloat(nearest), {0, 1}};
  }
  const auto whole = std::floor(scaled);
  const auto rest = scaled - whole;
  return Offset{uhugeint_t::FromFloat(whole), {rest, 1 - rest}};
}

bool IsNear(const double value, const double part, const double slack) {
  return std::abs(value - part) <=
         std::clamp(slack * part, 0x1p-63, kPrecision);
}

Ratio FindSimplest(const double part) {
  SDB_ASSERT(part >= 0 && part <= 1);
  auto [divisor, dividend] = ToRatio(part);
  Ratio before{.numerator = 1, .denominator = 0};
  Ratio ratio{.numerator = 0, .denominator = 1};
  while (
    !IsNear(ToDouble(ratio), part,
            ratio.denominator <= kSimpleParts ? kShortSlack : kLongSlack)) {
    absl::uint128 rest;
    const auto times = uhugeint_t::DivModUint128(dividend, divisor, rest);
    const Ratio next{
      .numerator = times * ratio.numerator + before.numerator,
      .denominator = times * ratio.denominator + before.denominator,
    };
    before = ratio;
    ratio = next;
    dividend = divisor;
    divisor = rest;
  }
  return ratio;
}

Ratio FindDigits(const double part) {
  for (double parts = 1e6; parts <= 1e15; parts *= 10) {
    const auto slack = [&] {
      if (parts <= static_cast<double>(kShortDecimalParts)) {
        return kShortSlack;
      }
      return parts <= 1e12 ? kLongSlack : 0;
    }();
    const auto chosen = std::nearbyint(part * parts);
    if (IsNear(chosen / parts, part, slack)) {
      return {
        .numerator = uhugeint_t::FromFloat(chosen),
        .denominator = uhugeint_t::FromFloat(parts),
      };
    }
  }
  return {
    .numerator = uhugeint_t::FromFloat(
      std::nearbyint(part * static_cast<double>(kBinaryParts))),
    .denominator = kBinaryParts,
  };
}

}  // namespace

Share FindShare(const double part, const bool from_end) {
  const auto simplest = FindSimplest(part);
  const auto ratio =
    simplest.denominator <= kSimpleParts ? simplest : FindDigits(part);
  const auto denominator = absl::Uint128Low64(ratio.denominator);
  const auto chosen = absl::Uint128Low64(ratio.numerator);
  const auto numerator = from_end ? denominator - chosen : chosen;
  Share share{.part = part, .from_end = from_end};
  if (numerator == denominator) {
    share.ratio.whole = 1;
    return share;
  }
  absl::uint128 rest = numerator;
  const auto high = uhugeint_t::DivModUint128(rest << 64, denominator, rest);
  const auto low = uhugeint_t::DivModUint128(rest << 64, denominator, rest);
  const bool rounded = rest != 0;
  share.ratio.rest = {
    .numerator = numerator,
    .denominator = denominator,
    .scaled = (high << 64) + low + rounded,
    .margin = std::numeric_limits<int64_t>::max() / denominator,
  };
  if (rounded) {
    share.surplus = absl::Uint128Low64(
      uhugeint_t::DivModUint128((denominator - rest) << 64, denominator, rest));
    share.most_count = share.ratio.rest.margin;
  }
  if (denominator > kShortDecimalParts) {
    share.least_rows = absl::Uint128Low64(
      std::min<absl::uint128>(simplest.denominator, kConvergentParts));
    share.most_count = std::min(share.most_count, share.least_rows - 1);
  }
  return share;
}

MixedNumber MultiplyMany(const uint64_t count, const Share& share) {
  SDB_ASSERT(share.ratio.whole == 0);
  if (count >= share.least_rows) {
    const auto length = static_cast<double>(count);
    const auto row = std::nearbyint(share.part * length);
    if (IsNear(row / length, share.part, kLongSlack)) {
      const auto found = static_cast<uint64_t>(row);
      return {.whole = share.from_end ? count - found : found};
    }
  }
  auto product = Multiply(count, share.ratio.rest);
  product.rest.scaled -=
    absl::Uint128High64(absl::uint128(count) * share.surplus);
  return product;
}

std::optional<absl::uint128> InterpolateOrdered(
  const OrderedRange& range, const absl::uint128 from, const Fraction& fraction,
  const absl::uint128 to, const InterpolationRounding rounding) {
  const auto distance = Distance(from, to);
  const auto* ratio = std::get_if<Ratio>(&fraction.magnitude);
  const auto offset =
    ratio ? Scale(distance, *ratio)
          : Scale(distance, std::get<Estimate>(fraction.magnitude));
  const bool down = (to < from) != fraction.negative;
  const auto mirror = down ? absl::Uint128Max() : 0;
  const auto start = from ^ mirror;
  const auto room = ((down ? range.min : range.max) ^ mirror) - start;
  if (!offset || offset->whole > room) {
    return std::nullopt;
  }
  const auto near = start + offset->whole;
  const absl::uint128 up =
    RoundsUp(offset->remainder, near < (range.zero ^ mirror),
             (near ^ mirror ^ std::min(from, to)) % 2 != 0, rounding);
  if (room - offset->whole < up) {
    return std::nullopt;
  }
  return (near + up) ^ mirror;
}

void ThrowOppositeInfinities() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Cannot interpolate between -infinity and infinity"));
}

}  // namespace duckdb
