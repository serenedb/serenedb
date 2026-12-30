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

#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numeric>
#include <optional>
#include <random>
#include <utility>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "server/function/scalar/operator/interpolate.hpp"

namespace {

using duckdb::Distance;
using duckdb::Estimate;
using duckdb::FloatingFraction;
using duckdb::Fraction;
using duckdb::hugeint_t;
using duckdb::InterpolationRounding;
using duckdb::MixedNumber;
using duckdb::OrderedRange;
using duckdb::ProperFraction;
using duckdb::Ratio;
using duckdb::Share;
using duckdb::uhugeint_t;

constexpr int kRowBits = 39;
constexpr int kPartBits = 24;
constexpr int kSimpleBits = 17;
constexpr int kFinestBits = 62;
constexpr std::array<uint64_t, 8> kTypedParts{
  100'000'000,         1'000'000'000,         10'000'000'000,
  100'000'000'000,     1'000'000'000'000,     10'000'000'000'000,
  100'000'000'000'000, 1'000'000'000'000'000,
};

constexpr OrderedRange kEverything{
  .min = 0,
  .zero = duckdb::kOrderedZero<hugeint_t>,
  .max = absl::Uint128Max(),
};

absl::uint128 RandomBits(std::mt19937_64& rng, int most) {
  const auto bits = 1 + static_cast<int>(rng() % most);
  return absl::MakeUint128(rng(), rng()) >> (128 - bits);
}

uint64_t RandomSmallOrLarge(std::mt19937_64& rng, int most) {
  const auto value = absl::Uint128Low64(RandomBits(rng, most));
  return rng() % 4 == 0 ? (~uint64_t{0} >> (64 - most)) - value : value;
}

double RandomDecimal(std::mt19937_64& rng, uint64_t parts) {
  return static_cast<double>(rng() % parts) / static_cast<double>(parts);
}

Share RandomShare(std::mt19937_64& rng) {
  const auto part = [&] {
    switch (rng() % 8) {
      case 0:
        return std::ldexp(static_cast<double>(rng() >> 11), -53);
      case 1:
      case 2:
        return RandomDecimal(rng, kTypedParts[rng() % kTypedParts.size()]);
      default: {
        const auto parts = 1 + RandomSmallOrLarge(rng, kPartBits);
        const auto chosen = RandomSmallOrLarge(rng, kPartBits) % (parts + 1);
        return static_cast<double>(chosen) / static_cast<double>(parts);
      }
    }
  }();
  return duckdb::FindShare(part, rng() % 2);
}

ProperFraction RandomRest(std::mt19937_64& rng) {
  return duckdb::Multiply(RandomSmallOrLarge(rng, kRowBits), RandomShare(rng))
    .rest;
}

struct Step {
  absl::uint128 distance;
  Ratio ratio;
  absl::uint128 whole;
  absl::uint128 rest;
};

// distance * numerator / denominator is known without wide arithmetic when the
// distance is a multiple of the denominator and a small part.
Step RandomStep(std::mt19937_64& rng) {
  const auto numerator = RandomBits(rng, 125);
  const auto numerator_bits =
    std::bit_width(static_cast<unsigned __int128>(numerator));
  const auto denominator =
    std::max<absl::uint128>(RandomBits(rng, rng() % 2 ? 64 : 120), 1);
  const auto times = std::min(RandomBits(rng, 126 - numerator_bits),
                              (absl::Uint128Max() >> 2) / denominator);
  const auto part =
    std::max<absl::uint128>(RandomBits(rng, 127 - numerator_bits), 1);
  const auto product = part * numerator;
  return {
    .distance = denominator * times + part,
    .ratio = {.numerator = numerator, .denominator = denominator},
    .whole = times * numerator + product / denominator,
    .rest = product % denominator,
  };
}

absl::uint128 Round(const Step& step, absl::uint128 near, absl::uint128 next,
                    absl::uint128 smallest, InterpolationRounding rounding) {
  if (step.rest == 0) {
    return near;
  }
  const auto zero = kEverything.zero;
  const bool next_is_smaller = Distance(next, zero) < Distance(near, zero);
  const auto missing = step.ratio.denominator - step.rest;
  if (rounding == InterpolationRounding::TowardsZero) {
    return next_is_smaller ? next : near;
  }
  if (step.rest != missing) {
    return step.rest < missing ? near : next;
  }
  if (rounding == InterpolationRounding::NearestTieAwayFromZero) {
    return next_is_smaller ? near : next;
  }
  return Distance(near, smallest) % 2 == 0 ? near : next;
}

void ExpectShare(double part, uint64_t numerator, uint64_t denominator) {
  for (const bool from_end : {false, true}) {
    const auto [whole, rest] = duckdb::FindShare(part, from_end).ratio;
    const auto expected = from_end ? denominator - numerator : numerator;
    ASSERT_LT(rest.numerator, rest.denominator);
    ASSERT_EQ(
      (absl::uint128(whole) * rest.denominator + rest.numerator) * denominator,
      absl::uint128(expected) * rest.denominator)
      << absl::StrCat(numerator, " / ", denominator);
  }
}

TEST(InterpolateTest, SimpleRatiosAndDecimalsAreFound) {
  std::mt19937_64 rng{17};
  uint64_t power = 1;
  for (int decimals = 0; decimals <= 15; ++decimals, power *= 10) {
    for (size_t round = 0; round < 1000; ++round) {
      const auto digits = rng() % (power + 1);
      ExpectShare(static_cast<double>(digits) / static_cast<double>(power),
                  digits, power);
    }
  }
  for (size_t round = 0; round < 10000; ++round) {
    const auto parts = 1 + rng() % (uint64_t{1} << (1 + rng() % kSimpleBits));
    const auto chosen = rng() % (parts + 1);
    const auto part = static_cast<double>(chosen) / static_cast<double>(parts);
    ExpectShare(part, chosen, parts);
    ExpectShare(1 - part, parts - chosen, parts);
  }
  ExpectShare(0.1 + 0.2, 3, 10);
  ExpectShare(1 - 0.9999, 1, 10'000);
  ExpectShare(1 - 0.999999, 1, 1'000'000);
  ExpectShare(1 - 0.12345678, 87'654'322, 100'000'000);
  ExpectShare(1e-15, 1, 1'000'000'000'000'000);
  ExpectShare(std::nextafter(1, 0), 1, 1);
  ExpectShare(std::numeric_limits<double>::denorm_min(), 0, 1);
}

TEST(InterpolateTest, OtherFractionsStayWhatTheyAre) {
  std::mt19937_64 rng{17};
  size_t binary = 0;
  for (size_t round = 0; round < 10000; ++round) {
    const auto part =
      std::ldexp(static_cast<double>(rng() >> 11), -53 - int(rng() % 40));
    const auto [whole, rest] = duckdb::FindShare(part, false).ratio;
    const Ratio ratio{rest.numerator, rest.denominator};
    ASSERT_NEAR(whole + duckdb::ToDouble(ratio), part,
                std::max(std::ldexp(part, -50), std::ldexp(1, -63)));
    if (rest.denominator == uint64_t{1} << kFinestBits) {
      ++binary;
      ASSERT_EQ(rest.numerator, std::nearbyint(std::ldexp(part, kFinestBits)));
    }
  }
  EXPECT_GT(binary, 8000);
}

TEST(InterpolateTest, MultiplesOfAShareAreExact) {
  const auto expect = [](const MixedNumber& product, uint64_t count,
                         const ProperFraction& fraction) {
    const auto exact = absl::uint128(count) * fraction.numerator;
    ASSERT_EQ(product.whole, exact / fraction.denominator);
    ASSERT_EQ(product.rest.numerator, exact % fraction.denominator);
    ASSERT_EQ(product.rest.denominator, fraction.denominator);
  };
  std::mt19937_64 rng{17};
  size_t beyond_margin = 0;
  for (size_t round = 0; round < 300000; ++round) {
    const auto share = RandomShare(rng);
    if (share.ratio.whole != 0) {
      continue;
    }
    const auto rows = RandomSmallOrLarge(rng, kRowBits);
    const auto rank = duckdb::Multiply(rows, share);
    if (rank.rest.denominator != share.ratio.rest.denominator) {
      ASSERT_GE(rows, share.least_rows);
      ASSERT_EQ(rank.rest.numerator, 0);
      const auto row = share.from_end ? rows - rank.whole : rank.whole;
      ASSERT_NEAR(static_cast<double>(row) / static_cast<double>(rows),
                  share.part, std::numeric_limits<double>::epsilon());
      continue;
    }
    expect(rank, rows, share.ratio.rest);
    beyond_margin += rows > rank.rest.margin;
    const auto distance = RandomSmallOrLarge(rng, 64);
    expect(duckdb::Multiply(distance, rank.rest), distance, rank.rest);
  }
  EXPECT_GT(beyond_margin, 10000);
}

TEST(InterpolateTest, TheShareOfARowIsThatRow) {
  std::mt19937_64 rng{17};
  const auto expect = [&](double part, uint64_t row, uint64_t count) {
    const bool from_end = rng() % 2;
    const auto rank =
      duckdb::Multiply(count, duckdb::FindShare(part, from_end));
    ASSERT_EQ(rank.whole, from_end ? count - row : row)
      << absl::StrCat(row, " / ", count);
    ASSERT_EQ(rank.rest.numerator, 0) << absl::StrCat(row, " / ", count);
  };
  for (size_t round = 0; round < 300000; ++round) {
    const auto count = 1 + rng() % (uint64_t{1} << (1 + rng() % 30));
    const auto row = rng() % (count + 1);
    const auto part = static_cast<double>(row) / static_cast<double>(count);
    expect(part, row, count);
    if (part < 0.9) {
      expect(1 - part, count - row, count);
    }
  }
  for (const auto parts : kTypedParts) {
    const auto most_times = (uint64_t{1} << kRowBits) / parts;
    for (size_t round = 0; most_times > 0 && round < 10000; ++round) {
      const auto times = 1 + rng() % most_times;
      const auto row = rng() % parts;
      expect(static_cast<double>(row) / static_cast<double>(parts), times * row,
             times * parts);
    }
  }
}

TEST(InterpolateTest, NoRowIsTakenForItsNeighbour) {
  const auto expect = [](double part, uint64_t count, uint64_t whole) {
    const auto rank = duckdb::Multiply(count, duckdb::FindShare(part, false));
    EXPECT_EQ(rank.whole, whole);
    EXPECT_GT(rank.rest.numerator, 0);
  };
  expect(0.6666667, 1'000'000'003, 666'666'702);
  expect(1.0 / 123'456'789, 246'913'579, 2);
}

TEST(InterpolateTest, RanksRiseWithTheFraction) {
  std::mt19937_64 rng{17};
  for (size_t round = 0; round < 20000; ++round) {
    const auto count = 1 + rng() % (uint64_t{1} << (1 + rng() % kSimpleBits));
    auto part =
      static_cast<double>(rng() % (count + 1)) / static_cast<double>(count);
    for (auto steps = rng() % 24; steps > 0; --steps) {
      part = std::nextafter(part, 0);
    }
    uint64_t before = 0;
    for (size_t step = 0; step < 48 && part <= 1; ++step) {
      const auto rank =
        duckdb::Multiply(count, duckdb::FindShare(part, false)).whole;
      ASSERT_GE(rank, before) << absl::StrCat(part, " of ", count);
      before = rank;
      part = std::nextafter(part, 2);
    }
  }
}

TEST(InterpolateTest, RatiosAreExact) {
  std::mt19937_64 rng{17};
  size_t wide = 0;
  size_t outside = 0;
  for (size_t round = 0; round < 300000; ++round) {
    const auto step = RandomStep(rng);
    const bool falling = rng() % 2;
    const bool negative = rng() % 3 == 0;
    auto from = RandomBits(rng, 128);
    from = falling ? std::max(from, step.distance)
                   : std::min(from, absl::Uint128Max() - step.distance);
    const auto to = falling ? from - step.distance : from + step.distance;
    const auto rounding = static_cast<InterpolationRounding>(rng() % 3);
    const bool down = falling != negative;
    const auto room = down ? from : absl::Uint128Max() - from;
    std::optional<absl::uint128> expected;
    if (step.whole <= room && (step.rest == 0 || step.whole < room)) {
      const auto near = down ? from - step.whole : from + step.whole;
      expected = Round(step, near, down ? near - 1 : near + 1,
                       std::min(from, to), rounding);
    } else if (step.whole <= room) {
      continue;
    }
    outside += !expected;
    wide += step.ratio.numerator > absl::Uint128Max() / step.distance;
    ASSERT_EQ(
      duckdb::InterpolateOrdered(
        kEverything, from,
        Fraction{.magnitude = step.ratio, .negative = negative}, to, rounding),
      expected)
      << absl::StrCat("from ", from, " to ", to, " by ", step.ratio.numerator,
                      " / ", step.ratio.denominator, ", negative ", negative,
                      ", rounding ", static_cast<int>(rounding));
  }
  EXPECT_GT(wide, 50000);
  EXPECT_GT(outside, 10000);
}

template<typename T>
class InterpolateTypedTest : public testing::Test {};

using IntegerTypes =
  testing::Types<int8_t, int16_t, int32_t, int64_t, uint8_t, uint16_t, uint32_t,
                 uint64_t, hugeint_t, uhugeint_t>;
TYPED_TEST_SUITE(InterpolateTypedTest, IntegerTypes);

TYPED_TEST(InterpolateTypedTest, EveryWayGivesTheSame) {
  std::mt19937_64 rng{17};
  const auto random_value = [&] -> TypeParam {
    const auto bits = RandomBits(rng, 8 * sizeof(TypeParam));
    return duckdb::FromUnsigned<TypeParam>(rng() % 2 ? bits : ~bits);
  };
  for (size_t round = 0; round < 300000; ++round) {
    auto from = random_value();
    auto to = rng() % 4 ? random_value() : from;
    if (to < from) {
      std::swap(from, to);
    }
    const auto distance = duckdb::ToOrdered(to) - duckdb::ToOrdered(from);
    ASSERT_EQ(Distance(from, to), distance);
    ASSERT_EQ(Distance(to, from), distance);
    const auto fraction = RandomRest(rng);
    const Ratio ratio{fraction.numerator, fraction.denominator};
    const auto rounding = static_cast<InterpolationRounding>(rng() % 3);
    const auto expected =
      duckdb::FromOrdered<TypeParam>(*duckdb::InterpolateOrdered(
        duckdb::kWholeRange<TypeParam>, duckdb::ToOrdered(from),
        Fraction{.magnitude = ratio}, duckdb::ToOrdered(to), rounding));
    ASSERT_EQ(duckdb::InterpolateBetween(from, fraction, to, rounding),
              expected)
      << absl::StrCat("from ", duckdb::ToOrdered(from), " to ",
                      duckdb::ToOrdered(to), " by ", ratio.numerator, " / ",
                      ratio.denominator, ", rounding ",
                      static_cast<int>(rounding));
    if (rounding == InterpolationRounding::TowardsZero) {
      ASSERT_EQ(duckdb::Interpolate(from, Fraction{.magnitude = ratio}, to),
                expected);
      const Ratio back{ratio.denominator - ratio.numerator, ratio.denominator};
      ASSERT_EQ(duckdb::Interpolate(to, Fraction{.magnitude = back}, from),
                expected);
    }
  }
}

TEST(InterpolateTest, ResultsOutsideTheRangeAreRefused) {
  const auto zero = kEverything.zero;
  const OrderedRange range{.min = zero - 10, .zero = zero, .max = zero + 10};
  const auto interpolate = [&](int from, Fraction fraction, int to) {
    return duckdb::InterpolateOrdered(
      range, zero + from, fraction, zero + to,
      InterpolationRounding::NearestTieAwayFromZero);
  };
  const Fraction twice{.magnitude = Ratio{2, 1}};
  EXPECT_EQ(interpolate(0, twice, 5), zero + 10);
  EXPECT_EQ(interpolate(0, twice, 6), std::nullopt);
  EXPECT_EQ(interpolate(0, twice, -5), zero - 10);
  EXPECT_EQ(interpolate(0, twice, -6), std::nullopt);
  const Fraction back{.magnitude = Ratio{3, 2}, .negative = true};
  EXPECT_EQ(interpolate(0, back, 6), zero - 9);
  EXPECT_EQ(interpolate(0, back, 7), std::nullopt);
  EXPECT_EQ(interpolate(0, back, -7), std::nullopt);
  const Fraction all{.magnitude = Ratio{absl::Uint128Max(), 1}};
  EXPECT_EQ(interpolate(3, all, 3), zero + 3);
  EXPECT_EQ(interpolate(3, all, 5), std::nullopt);
}

TEST(InterpolateTest, EstimatesOfARatioFallOnItsRows) {
  static constexpr OrderedRange kBigints{
    .min = 0,
    .zero = duckdb::kOrderedZero<int64_t>,
    .max = std::numeric_limits<uint64_t>::max(),
  };
  const auto interpolate = [](int64_t from, double position, int64_t to) {
    const Fraction fraction{
      .magnitude = Estimate{std::abs(position),
                            4 * std::numeric_limits<double>::epsilon()},
      .negative = std::signbit(position),
    };
    return duckdb::FromOrdered<int64_t>(*duckdb::InterpolateOrdered(
      kBigints, duckdb::ToOrdered(from), fraction, duckdb::ToOrdered(to),
      InterpolationRounding::NearestTieToEvenOffset));
  };
  for (int i = 0; i <= 100; ++i) {
    EXPECT_EQ(interpolate(0, i / 100.0, 100), i);
    EXPECT_EQ(interpolate(100, i / 100.0, 0), 100 - i);
    EXPECT_EQ(interpolate(0, -i / 100.0, 100), -i);
    EXPECT_EQ(interpolate(0, i / 100.0, 1000000000000), i * 10000000000);
  }
  EXPECT_EQ(interpolate(4, -0.5, 1), 5);
  EXPECT_EQ(interpolate(4, 1.5, 1), -1);
  EXPECT_EQ(interpolate(-1, 1.5, 4611686018427387904), 6917529027641081857);
  EXPECT_EQ(interpolate(-1, 1e-30, 4611686018427387904), -1);
  EXPECT_EQ(interpolate(0, 3e-18, 1000000000000000000), 3);
  EXPECT_EQ(interpolate(0, 1e-17, 1000000000000000000), 10);
  EXPECT_EQ(interpolate(0, 0.29, 1000000000000000), 290000000000000);
  EXPECT_EQ(interpolate(0, 1e-6, std::numeric_limits<int64_t>::max()),
            9223372036855);
}

TEST(InterpolateTest, EstimatesCoverEveryDistance) {
  const auto zero = kEverything.zero;
  const auto interpolate = [&](absl::uint128 distance, double position) {
    return duckdb::InterpolateOrdered(
      kEverything, 0, Fraction{.magnitude = Estimate{position, 0}}, distance,
      InterpolationRounding::NearestTieToEvenOffset);
  };
  EXPECT_EQ(interpolate(zero, 0x1p-20), zero >> 20);
  EXPECT_EQ(interpolate(zero, 0x1p-100), zero >> 100);
  EXPECT_EQ(interpolate(zero, 0x1p-127), 1);
  EXPECT_EQ(interpolate(zero, 0x1p-200), 0);
  EXPECT_EQ(interpolate(zero, 1.75), zero + (zero >> 1) + (zero >> 2));
  EXPECT_EQ(interpolate(zero, 2), std::nullopt);
  EXPECT_EQ(interpolate(1, 0x1p127), zero);
  EXPECT_EQ(interpolate(absl::uint128(1) << 60, 0x1.8p60), absl::uint128(3)
                                                             << 119);
  EXPECT_EQ(interpolate(absl::uint128(1) << 60, 0x1p68), std::nullopt);
  EXPECT_EQ(interpolate(1, std::numeric_limits<double>::infinity()),
            std::nullopt);
  EXPECT_EQ(interpolate(4, 0x1p127), std::nullopt);
  EXPECT_EQ(interpolate(0, std::numeric_limits<double>::infinity()), 0);
}

TEST(InterpolateTest, EqualDoublesStayWhatTheyAre) {
  std::mt19937_64 rng{17};
  for (size_t round = 0; round < 100000; ++round) {
    const auto rest = RandomRest(rng);
    const auto value = std::bit_cast<double>(rng());
    const auto real = std::bit_cast<float>(static_cast<uint32_t>(rng()));
    if (std::isnan(value) || std::isnan(real) || rest.numerator == 0) {
      continue;
    }
    const FloatingFraction fraction(rest);
    ASSERT_EQ(duckdb::Interpolate(value, fraction, value), value);
    ASSERT_EQ(duckdb::Interpolate(real, fraction, real), real);
  }
  for (const auto part : {0.25, 0.5, 0.75}) {
    const FloatingFraction fraction(duckdb::FindShare(part, false).ratio.rest);
    EXPECT_TRUE(std::signbit(duckdb::Interpolate(-0.0, fraction, -0.0)));
    EXPECT_FALSE(std::signbit(duckdb::Interpolate(0.0, fraction, 0.0)));
    EXPECT_TRUE(std::signbit(duckdb::Interpolate(-0.0F, fraction, -0.0F)));
  }
}

TEST(InterpolateTest, HalvesOfDoublesAreRoundedOnce) {
  std::mt19937_64 rng{17};
  const FloatingFraction half(duckdb::FindShare(0.5, false).ratio.rest);
  for (size_t round = 0; round < 100000; ++round) {
    const auto from = static_cast<int64_t>(rng()) >> (10 + rng() % 50);
    const auto to = static_cast<int64_t>(rng()) >> (10 + rng() % 50);
    ASSERT_EQ(duckdb::Interpolate(static_cast<double>(from), half,
                                  static_cast<double>(to)),
              static_cast<double>(from + to) / 2);
  }
}

TEST(InterpolateTest, DoublesOnALineAreExact) {
  std::mt19937_64 rng{17};
  for (size_t round = 0; round < 10000; ++round) {
    const auto start = 1000 + (rng() >> (12 + rng() % 40));
    const auto from = static_cast<double>(start);
    const auto to = static_cast<double>(start + 100);
    for (int i = 1; i < 100; ++i) {
      const auto expected = static_cast<double>(start + i);
      const Ratio ratio{absl::uint128(i), 100};
      const FloatingFraction share(
        duckdb::FindShare(i / 100.0, false).ratio.rest);
      ASSERT_EQ(duckdb::Interpolate(from, share, to), expected)
        << absl::StrCat(start, " + ", i);
      ASSERT_EQ(duckdb::Interpolate(from, Fraction{.magnitude = ratio}, to),
                expected);
      ASSERT_EQ(duckdb::Interpolate(-from, Fraction{.magnitude = ratio}, -to),
                -expected);
    }
  }
}

TEST(InterpolateTest, DoublesContinueALine) {
  const auto interpolate = [](double from, auto magnitude, bool negative,
                              double to) {
    return duckdb::Interpolate(
      from, Fraction{.magnitude = magnitude, .negative = negative}, to);
  };
  EXPECT_EQ(interpolate(0.1, Ratio{7, 1}, false, 0.1), 0.1);
  EXPECT_EQ(interpolate(0.1, Ratio{7, 1}, true, 0.1), 0.1);
  EXPECT_EQ(interpolate(1, Ratio{3, 1}, false, 2), 4);
  EXPECT_EQ(interpolate(1, Ratio{3, 1}, true, 2), -2);
  EXPECT_EQ(interpolate(1, Estimate{3, 0}, false, 2), 4);
  EXPECT_EQ(interpolate(1, Estimate{3, 0}, true, 2), -2);
  EXPECT_EQ(interpolate(10, Estimate{0.75, 0}, false, 20), 17.5);
  EXPECT_EQ(interpolate(20, Ratio{1, 4}, false, 10), 17.5);
}

TEST(InterpolateTest, InfiniteDoublesHideFiniteOnes) {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  constexpr auto kLargest = std::numeric_limits<double>::max();
  for (const auto part : {0.25, 0.5, 0.75}) {
    const FloatingFraction fraction(duckdb::FindShare(part, false).ratio.rest);
    EXPECT_EQ(duckdb::Interpolate(-kInfinity, fraction, -1.0), -kInfinity);
    EXPECT_EQ(duckdb::Interpolate(-1.0, fraction, kInfinity), kInfinity);
    EXPECT_TRUE(
      std::isnan(duckdb::Interpolate(-kInfinity, fraction, kInfinity)));
    EXPECT_EQ(duckdb::Interpolate(-std::numeric_limits<float>::infinity(),
                                  fraction, -1.0F),
              -std::numeric_limits<float>::infinity());
    EXPECT_DOUBLE_EQ(duckdb::Interpolate(-kLargest, fraction, kLargest),
                     kLargest * (2 * part - 1));
  }
}

}  // namespace
