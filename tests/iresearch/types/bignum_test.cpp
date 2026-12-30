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

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>
#include <gtest/gtest.h>

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "tests/iresearch/wide_number.hpp"

namespace tests {
namespace {

namespace bignum = duckdb::bignum;

using duckdb::ArenaAllocator;
using duckdb::bignum_t;
using duckdb::string_t;
using duckdb::TextFailure;

std::string TextOf(const Wide& number) {
  auto rest = MagnitudeOf(number);
  std::string text;
  do {
    uint64_t digit = 0;
    for (auto& limb : rest | std::views::reverse) {
      const auto next = absl::MakeUint128(digit, limb);
      limb = absl::Uint128Low64(next / 10);
      digit = absl::Uint128Low64(next % 10);
    }
    text.push_back(static_cast<char>('0' + digit));
  } while (rest != Wide{});
  if (IsNegative(number)) {
    text.push_back('-');
  }
  absl::c_reverse(text);
  return text;
}

TEST(BignumTest, StoresNumbersOfEveryLength) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  WideNumbers numbers{1};
  for (size_t bytes = 1; bytes != sizeof(Wide); ++bytes) {
    for (int round = 0; round != 20; ++round) {
      const auto number = numbers.Next(bytes);
      const auto sign = IsNegative(number) ? ~uint64_t{0} : 0;
      ASSERT_NO_FATAL_FAILURE(
        Expect(number, bignum::FromLimbs(arena, MagnitudeOf(number), sign)));
      ASSERT_NO_FATAL_FAILURE(
        Expect(Negated(number), bignum::Negate(arena, Stored(arena, number))));
    }
  }
  const auto zero = Stored(arena, Wide{});
  ASSERT_TRUE(bignum::IsZero(zero));
  ASSERT_NO_FATAL_FAILURE(Expect(Wide{}, bignum::Negate(arena, zero)));
  ASSERT_NO_FATAL_FAILURE(Expect(Wide{}, bignum::FromLimbs(arena, Wide{}, 0)));
}

TEST(BignumTest, RejectsDamagedValues) {
  const auto is_valid = [](std::string_view bytes) {
    return bignum::IsValid(bignum_t{string_t{bytes}});
  };
  ASSERT_TRUE(is_valid({"\x80\x00\x01\x00", 4}));
  ASSERT_TRUE(is_valid({"\x7f\xff\xfe\xfe", 4}));
  ASSERT_FALSE(is_valid(""));
  ASSERT_FALSE(is_valid({"\x80\x00\x01", 3}));
  ASSERT_FALSE(is_valid({"\x80\x00\x02\x01", 4}));
  ASSERT_FALSE(is_valid({"\x80\x00\x01\x01\x01", 5}));
  ASSERT_FALSE(is_valid({"\x80\x00\x02\x00\x01", 5}));
  ASSERT_FALSE(is_valid({"\x7f\xff\xfe\xff", 4}));
  ASSERT_FALSE(is_valid({"\x7f\xff\xfd\xff\xfe", 5}));
  ASSERT_FALSE(is_valid({"\xff\xff\xfe\xfe", 4}));

  std::string longest(bignum::kHeaderBytes + bignum::kMaxBytes, '\1');
  longest.replace(0, bignum::kHeaderBytes, "\xff\xff\xff");
  ASSERT_TRUE(is_valid(longest));
  longest.push_back('\1');
  ASSERT_FALSE(is_valid(longest));
  longest.replace(0, bignum::kHeaderBytes, std::string_view{"\x80\0\0", 3});
  ASSERT_FALSE(is_valid(longest));
}

TEST(BignumTest, AddsAndSubtractsNumbersOfEveryLength) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  bignum::Arithmetic arithmetic{arena, nullptr};
  WideNumbers numbers{2};
  const auto check = [&](const Wide& left, const Wide& right) {
    const auto first = Stored(arena, left);
    const auto second = Stored(arena, right);
    ASSERT_NO_FATAL_FAILURE(
      Expect(Plus(left, right), arithmetic.Add(first, second, false)));
    ASSERT_NO_FATAL_FAILURE(
      Expect(Plus(left, Negated(right)), arithmetic.Add(first, second, true)));
  };
  const auto values = WideNumbersAroundByteBoundaries();
  for (const auto& left : values) {
    for (const auto& right : values) {
      ASSERT_NO_FATAL_FAILURE(check(left, right));
    }
    arena.Reset();
  }
  std::vector<size_t> lengths(60);
  absl::c_iota(lengths, 1);
  while (lengths.back() < 175) {
    lengths.push_back(lengths.back() + 1 + numbers.Below(8));
  }
  for (const auto left : lengths) {
    for (const auto right : lengths) {
      const auto first = numbers.Next(left);
      const auto second = numbers.Next(right);
      ASSERT_NO_FATAL_FAILURE(check(first, second));
      ASSERT_NO_FATAL_FAILURE(check(first, first));
      ASSERT_NO_FATAL_FAILURE(check(first, Plus(first, WideOf(1))));
      ASSERT_NO_FATAL_FAILURE(check(first, Plus(Negated(first), second)));
    }
    arena.Reset();
  }
}

TEST(BignumTest, SumsNumbersOfEveryLength) {
  constexpr std::array<size_t, 6> kLongest{2, 15, 16, 17, 90, 180};
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  WideNumbers numbers{3};
  for (int round = 0; round != 3000; ++round) {
    std::array<bignum::Sum, 2> sums;
    std::array<Wide, 2> expected{};
    const std::array longest{
      kLongest[numbers.Below(kLongest.size())],
      kLongest[numbers.Below(kLongest.size())],
    };
    for (auto rows = numbers.Below(20); rows != 0; --rows) {
      const auto at = numbers.Below(2);
      const auto number = numbers.Next(1 + numbers.Below(longest[at]));
      const auto value = Stored(arena, number);
      const auto count = numbers.Below(4) == 0 ? numbers.Below(5) : 1;
      if (count == 1) {
        bignum::Add(arena, sums[at], value);
      } else {
        bignum::AddRepeated(arena, sums[at], value, count);
      }
      expected[at] = Plus(expected[at], Times(number, WideOf(count)));
      ASSERT_NO_FATAL_FAILURE(
        Expect(expected[at], bignum::Total(arena, sums[at])));
    }
    bignum::Merge(arena, sums[0], sums[1]);
    ASSERT_NO_FATAL_FAILURE(
      Expect(Plus(expected[0], expected[1]), bignum::Total(arena, sums[0])));
    arena.Reset();
  }
}

TEST(BignumTest, SumsRepeatedNumbersPastTheirOwnLength) {
  constexpr int64_t kMaxCount = std::numeric_limits<int64_t>::max();
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  for (const auto& number : WideNumbersAroundByteBoundaries()) {
    const auto value = Stored(arena, number);
    for (const auto count : {int64_t{0}, int64_t{3}, kMaxCount}) {
      bignum::Sum sum;
      bignum::AddRepeated(arena, sum, value, count);
      ASSERT_NO_FATAL_FAILURE(
        Expect(Times(number, WideOf(count)), bignum::Total(arena, sum)));
    }
  }
}

TEST(BignumTest, MultipliesAndDividesNumbersOfEveryLength) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  bignum::Arithmetic arithmetic{arena, nullptr};
  const auto check = [&](const Wide& left, const Wide& right) {
    const auto first = Stored(arena, left);
    const auto second = Stored(arena, right);
    ASSERT_NO_FATAL_FAILURE(
      Expect(Times(left, right), arithmetic.Multiply(first, second)));
    if (right == Wide{}) {
      return;
    }
    const auto quotient = arithmetic.Divide(first, second, false);
    const auto remainder = Plus(left, Negated(Times(WideOf(quotient), right)));
    ASSERT_NO_FATAL_FAILURE(Expect(WideOf(quotient), quotient));
    ASSERT_NO_FATAL_FAILURE(
      Expect(remainder, arithmetic.Divide(first, second, true)));
    ASSERT_TRUE(IsRemainder(remainder, left, right));
  };
  const auto values = WideNumbersAroundByteBoundaries();
  for (const auto& left : values) {
    for (const auto& right : values) {
      ASSERT_NO_FATAL_FAILURE(check(left, right));
    }
    arena.Reset();
  }
  WideNumbers numbers{4};
  for (int round = 0; round != 10000; ++round) {
    const auto divisor = numbers.Next(1 + numbers.Below(60));
    for (auto rows = 1 + numbers.Below(3); rows != 0; --rows) {
      ASSERT_NO_FATAL_FAILURE(
        check(numbers.Next(1 + numbers.Below(120)), divisor));
    }
    arena.Reset();
  }
}

TEST(BignumTest, DividesNumbersWithSmallQuotients) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  bignum::Arithmetic arithmetic{arena, nullptr};
  WideNumbers numbers{8};
  const auto check = [&](const Wide& quotient, const Wide& divisor,
                         const Wide& remainder) {
    const auto number =
      Stored(arena, Plus(Times(quotient, divisor), remainder));
    const auto by = Stored(arena, divisor);
    ASSERT_NO_FATAL_FAILURE(
      Expect(quotient, arithmetic.Divide(number, by, false)));
    ASSERT_NO_FATAL_FAILURE(
      Expect(remainder, arithmetic.Divide(number, by, true)));
  };
  for (size_t bytes = 17; bytes != 60; ++bytes) {
    for (int bit = 0; bit != 48; ++bit) {
      const auto power = uint64_t{1} << bit;
      const auto quotient = WideOf(power - 1 + numbers.Below(power));
      const auto divisor = MagnitudeOf(numbers.Next(bytes));
      std::vector<Wide> remainders{Wide{}, WideOf(1)};
      for (const int shift : {1, 8, 9, 10, 11, 12, 20}) {
        remainders.push_back(ShiftedRight(divisor, shift));
      }
      for (const auto& remainder : remainders) {
        const auto opposite = Plus(divisor, Negated(remainder));
        ASSERT_NO_FATAL_FAILURE(check(quotient, divisor, remainder));
        ASSERT_NO_FATAL_FAILURE(
          check(Negated(quotient), divisor, Negated(remainder)));
        if (opposite != divisor) {
          ASSERT_NO_FATAL_FAILURE(check(quotient, divisor, opposite));
          ASSERT_NO_FATAL_FAILURE(
            check(quotient, Negated(divisor), Negated(opposite)));
        }
      }
    }
    arena.Reset();
  }
}

TEST(BignumTest, WritesAndReadsText) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  bignum::Text text{nullptr};
  WideNumbers numbers{5};
  const auto read = [&](const Wide& expected, const std::string& spelling) {
    bignum_t value;
    ASSERT_EQ(TextFailure::NONE, text.Read(string_t{spelling}, arena, value))
      << spelling;
    ASSERT_NO_FATAL_FAILURE(Expect(expected, value)) << spelling;
  };
  for (size_t bytes = 1; bytes != 180; ++bytes) {
    for (int round = 0; round != 8; ++round) {
      const auto number = numbers.Next(bytes);
      const auto written = TextOf(number);
      ASSERT_EQ(written, bignum::ToString(Stored(arena, number)));
      const auto away = Plus(number, WideOf(IsNegative(number) ? -1 : 1));
      const auto digits = TextOf(MagnitudeOf(number));
      const auto* const sign = IsNegative(number) ? "-" : "+";
      ASSERT_NO_FATAL_FAILURE(read(number, written));
      ASSERT_NO_FATAL_FAILURE(read(number, absl::StrCat(sign, "000", digits)));
      ASSERT_NO_FATAL_FAILURE(read(number, absl::StrCat(written, ".")));
      ASSERT_NO_FATAL_FAILURE(read(number, absl::StrCat(written, ".4999")));
      ASSERT_NO_FATAL_FAILURE(read(away, absl::StrCat(written, ".5")));
      ASSERT_NO_FATAL_FAILURE(read(number, absl::StrCat(written, "00e-2")));
    }
    arena.Reset();
  }
  auto power = WideOf(1);
  for (size_t digits = 1; digits != 200; ++digits) {
    const std::string nines(digits, '9');
    ASSERT_NO_FATAL_FAILURE(read(power, absl::StrCat("1e", digits - 1)));
    power = Times(power, WideOf(10));
    ASSERT_NO_FATAL_FAILURE(read(Plus(power, WideOf(-1)), nines));
    ASSERT_NO_FATAL_FAILURE(read(power, absl::StrCat(nines, ".9")));
    ASSERT_NO_FATAL_FAILURE(
      read(Negated(power), absl::StrCat("-", nines, ".5")));
  }
}

TEST(BignumTest, ReadsNoOtherText) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  bignum::Text text{nullptr};
  bignum_t value;
  for (const std::string_view wrong :
       {"", "-", "+", ".", "-.", "x", "--5", "5x", "1e",
        "123456789012345678901234567890x", "12345678901234567890.x",
        "1234567890123456789012345678901234567890-"}) {
    ASSERT_EQ(TextFailure::SYNTAX, text.Read(string_t{wrong}, arena, value))
      << wrong;
  }
}

template<typename T>
void CheckFloating(ArenaAllocator& arena, const Wide& number) {
  const auto text = TextOf(number);
  T expected;
  fast_float::from_chars(text.data(), text.data() + text.size(), expected);
  ASSERT_EQ(expected, bignum::ToFloating<T>(Stored(arena, number))) << text;
}

TEST(BignumTest, RoundsToTheNearestFloatingPointNumber) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  WideNumbers numbers{6};
  const auto check = [&](const Wide& number) {
    ASSERT_NO_FATAL_FAILURE(CheckFloating<double>(arena, number));
    ASSERT_NO_FATAL_FAILURE(CheckFloating<float>(arena, number));
  };
  for (size_t bytes = 1; bytes != 135; ++bytes) {
    for (int round = 0; round != 30; ++round) {
      ASSERT_NO_FATAL_FAILURE(check(numbers.Next(bytes)));
    }
    arena.Reset();
  }
  for (const int digits : {24, 53}) {
    auto power = WideOf(1);
    for (int shift = 0; shift != 1050; ++shift) {
      const auto mantissa = uint64_t{1} << (digits - 1) |
                            numbers.Below(uint64_t{1} << (digits - 1));
      const auto tie = Times(WideOf(2 * absl::int128{mantissa} + 1), power);
      power = Plus(power, power);
      ASSERT_NO_FATAL_FAILURE(check(tie));
      ASSERT_NO_FATAL_FAILURE(check(Negated(tie)));
      ASSERT_NO_FATAL_FAILURE(check(Plus(tie, WideOf(1))));
      ASSERT_NO_FATAL_FAILURE(check(Plus(tie, WideOf(-1))));
    }
    arena.Reset();
  }
}

TEST(BignumTest, ConvertsFloatingPointNumbers) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  WideNumbers numbers{7};
  bignum_t value;
  for (int exponent = 0; exponent != 1024; ++exponent) {
    for (int round = 0; round != 4; ++round) {
      const auto mantissa =
        uint64_t{1} << 52 | numbers.Below(uint64_t{1} << 52);
      const auto magnitude = std::nearbyint(
        std::ldexp(static_cast<double>(mantissa), exponent - 52));
      const auto number = round % 2 == 0 ? magnitude : -magnitude;
      ASSERT_TRUE(bignum::FromFloating(arena, number, value));
      ASSERT_TRUE(bignum::IsValid(value));
      ASSERT_EQ(absl::StrFormat("%.0f", number), bignum::ToString(value));
      ASSERT_EQ(number, bignum::ToFloating<double>(value));
    }
  }
  struct Rounded {
    double number;
    int integer;
  };
  for (const auto [number, integer] : {
         Rounded{0.0, 0},
         Rounded{-0.0, 0},
         Rounded{0.5, 0},
         Rounded{-0.5, 0},
         Rounded{1.5, 2},
         Rounded{2.5, 2},
         Rounded{-1.5, -2},
         Rounded{-2.5, -2},
         Rounded{2.7, 3},
       }) {
    ASSERT_TRUE(bignum::FromFloating(arena, number, value));
    ASSERT_NO_FATAL_FAILURE(Expect(WideOf(integer), value));
  }
  using Limits = std::numeric_limits<double>;
  for (const auto number :
       {Limits::infinity(), -Limits::infinity(), Limits::quiet_NaN()}) {
    ASSERT_FALSE(bignum::FromFloating(arena, number, value));
  }
}

template<typename T>
Wide WideOfInteger(const T& number) {
  if constexpr (std::is_integral_v<T>) {
    return WideOf(number);
  } else {
    auto wide = WideOf(std::is_same_v<T, duckdb::hugeint_t> &&
                           static_cast<int64_t>(number.upper) < 0
                         ? -1
                         : 0);
    wide[0] = number.lower;
    wide[1] = static_cast<uint64_t>(number.upper);
    return wide;
  }
}

template<typename T>
class BignumIntegerTest : public ::testing::Test {};

using Integers =
  ::testing::Types<int8_t, int16_t, int32_t, int64_t, uint8_t, uint16_t,
                   uint32_t, uint64_t, duckdb::hugeint_t, duckdb::uhugeint_t>;
TYPED_TEST_SUITE(BignumIntegerTest, Integers);

TYPED_TEST(BignumIntegerTest, ConvertsExactlyTheNumbersOfTheType) {
  ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  const auto fits = [&](const TypeParam& number) {
    const auto value = [&] {
      if constexpr (std::is_integral_v<TypeParam>) {
        return bignum::FromSmall(bignum::ToSmall(number));
      } else {
        return bignum::FromSmall(arena, bignum::ToSmall(number));
      }
    }();
    ASSERT_NO_FATAL_FAILURE(Expect(WideOfInteger(number), value));
    TypeParam back;
    ASSERT_TRUE(bignum::ToInteger(value, back));
    ASSERT_EQ(number, back);
  };
  const auto fails = [&](const Wide& number) {
    TypeParam result;
    ASSERT_FALSE(bignum::ToInteger(Stored(arena, number), result))
      << TextOf(number);
  };
  constexpr auto kLowest = duckdb::NumericLimits<TypeParam>::Minimum();
  constexpr auto kHighest = duckdb::NumericLimits<TypeParam>::Maximum();
  const auto lowest = WideOfInteger(kLowest);
  const auto highest = WideOfInteger(kHighest);
  for (int8_t i = 0; i != 100; ++i) {
    const TypeParam distance = static_cast<TypeParam>(i);
    ASSERT_NO_FATAL_FAILURE(fits(distance));
    ASSERT_NO_FATAL_FAILURE(fits(static_cast<TypeParam>(kLowest + distance)));
    ASSERT_NO_FATAL_FAILURE(fits(static_cast<TypeParam>(kHighest - distance)));
    ASSERT_NO_FATAL_FAILURE(fails(Plus(lowest, WideOf(-1 - i))));
    ASSERT_NO_FATAL_FAILURE(fails(Plus(highest, WideOf(1 + i))));
  }
  auto power = WideOf(1);
  for (int i = 0; i != 20; ++i) {
    power = Times(power, WideOf(absl::int128{1} << 64));
    ASSERT_NO_FATAL_FAILURE(fails(Plus(highest, power)));
    ASSERT_NO_FATAL_FAILURE(fails(Plus(lowest, Negated(power))));
  }
}

}  // namespace
}  // namespace tests
