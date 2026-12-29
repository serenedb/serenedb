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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <random>
#include <ranges>
#include <span>
#include <vector>

#include "iresearch/utils/interrupt_budget.hpp"
#include "iresearch/utils/math/limbs.hpp"

namespace {

namespace limbs = irs::limbs;

using Limbs = std::vector<uint64_t>;

class Numbers {
 public:
  explicit Numbers(uint64_t seed) : _rng{seed} {}

  size_t Below(size_t end) { return _rng() % end; }

  Limbs Next(size_t size) {
    Limbs number(size);
    const size_t kinds = Below(2) == 0 ? 1 : 8;
    uint64_t run = 0;
    for (auto& limb : number) {
      const auto kind = Below(kinds);
      if (kind == 1) {
        run = ~run;
      }
      limb = kind == 0 ? _rng() : run;
    }
    number.back() = std::max(number.back() >> Below(64), uint64_t{1});
    return number;
  }

 private:
  std::mt19937_64 _rng;
};

Limbs Product(std::span<const uint64_t> left, std::span<const uint64_t> right) {
  Limbs product(left.size() + right.size());
  for (size_t row = 0; row != right.size(); ++row) {
    uint64_t carry = 0;
    for (size_t i = 0; i != left.size(); ++i) {
      const auto next =
        absl::uint128{left[i]} * right[row] + product[row + i] + carry;
      product[row + i] = absl::Uint128Low64(next);
      carry = absl::Uint128High64(next);
    }
    product[row + left.size()] = carry;
  }
  return product;
}

void AddTo(Limbs& number, std::span<const uint64_t> other) {
  unsigned long long carry = 0;
  for (size_t i = 0; i != number.size(); ++i) {
    number[i] = __builtin_addcll(number[i], i < other.size() ? other[i] : 0,
                                 carry, &carry);
  }
}

bool IsLess(const Limbs& left, const Limbs& right) {
  return std::ranges::lexicographical_compare(left | std::views::reverse,
                                              right | std::views::reverse);
}

Limbs DecimalPartsOf(Limbs number, size_t count) {
  Limbs parts(count);
  for (auto& part : parts) {
    for (auto& limb : number | std::views::reverse) {
      const auto next = absl::MakeUint128(part, limb);
      limb = absl::Uint128Low64(next / limbs::kDecimalBase);
      part = absl::Uint128Low64(next % limbs::kDecimalBase);
    }
  }
  return parts;
}

void CheckMultiply(const Limbs& left, const Limbs& right) {
  irs::InterruptBudget budget{nullptr};
  Limbs room(limbs::MultiplyRoom(left.size(), right.size()));
  Limbs product(left.size() + right.size());
  limbs::Multiply(product.data(), left, right, room, budget);
  ASSERT_EQ(Product(left, right), product)
    << left.size() << " by " << right.size();
}

void CheckDivide(const Limbs& number, const Limbs& divisor) {
  irs::InterruptBudget budget{nullptr};
  Limbs normalized(divisor.size());
  const limbs::Divisor by{divisor, normalized.data()};
  Limbs room(by.DivideRoom(number.size()));
  Limbs quotient(number.size() - divisor.size() + 1);
  Limbs remainder(divisor.size());
  by.Divide(quotient.data(), remainder.data(), number, room, budget);
  ASSERT_TRUE(IsLess(remainder, divisor))
    << number.size() << " by " << divisor.size();
  auto whole = Product(quotient, divisor);
  AddTo(whole, remainder);
  whole.resize(limbs::Significant(whole));
  ASSERT_EQ(number, whole) << number.size() << " by " << divisor.size();
}

template<size_t N, size_t M>
void CheckFixedMultiply(Numbers& numbers) {
  for (int round = 0; round != 3000; ++round) {
    const auto left = numbers.Next(N);
    const auto right = numbers.Next(M);
    const auto product = limbs::Multiply(std::span<const uint64_t, N>{left},
                                         std::span<const uint64_t, M>{right});
    ASSERT_EQ(Product(left, right), Limbs(product.begin(), product.end()));
  }
}

void CheckDivideAround(const Limbs& quotient, const Limbs& divisor) {
  const auto multiple = Product(quotient, divisor);
  auto above = multiple;
  AddTo(above, Limbs{1});
  auto below = multiple;
  AddTo(below, Limbs(below.size(), ~uint64_t{0}));
  for (auto number : {multiple, above, below}) {
    number.resize(limbs::Significant(number));
    if (number.size() >= divisor.size()) {
      ASSERT_NO_FATAL_FAILURE(CheckDivide(number, divisor));
    }
  }
}

TEST(LimbsTest, MultipliesNumbersOfFixedLengths) {
  Numbers numbers{7};
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<2, 2>(numbers)));
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<4, 2>(numbers)));
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<4, 4>(numbers)));
}

TEST(LimbsTest, DividesByOneAndTwoLimbs) {
  Numbers numbers{8};
  const auto check = [&](absl::uint128 divisor) {
    Limbs by{absl::Uint128Low64(divisor), absl::Uint128High64(divisor)};
    by.resize(limbs::Significant(by));
    for (size_t size = by.size(); size != 5; ++size) {
      ASSERT_NO_FATAL_FAILURE(CheckDivide(Limbs(size, ~uint64_t{0}), by));
      const auto number = numbers.Next(size);
      ASSERT_NO_FATAL_FAILURE(
        CheckDivide(IsLess(number, by) ? by : number, by));
    }
    for (size_t size = 1; size != 3; ++size) {
      ASSERT_NO_FATAL_FAILURE(CheckDivideAround(Limbs(size, ~uint64_t{0}), by));
      ASSERT_NO_FATAL_FAILURE(CheckDivideAround(numbers.Next(size), by));
    }
  };
  for (int bit = 0; bit != 128; ++bit) {
    const auto power = absl::uint128{1} << bit;
    ASSERT_NO_FATAL_FAILURE(check(power));
    ASSERT_NO_FATAL_FAILURE(check(power + 1));
    ASSERT_NO_FATAL_FAILURE(check(power | (power - 1)));
    for (int round = 0; round != 20; ++round) {
      const auto random = numbers.Next(2);
      ASSERT_NO_FATAL_FAILURE(
        check(power | (absl::MakeUint128(random[1], random[0]) & (power - 1))));
    }
  }
  absl::uint128 power = 1;
  for (int digits = 0; digits != 39; ++digits) {
    ASSERT_NO_FATAL_FAILURE(check(power));
    power *= 10;
  }
}

TEST(LimbsTest, MultipliesNumbersOfEveryLength) {
  Numbers numbers{1};
  for (size_t left = 1; left != 130; ++left) {
    for (size_t right = 1; right < 130; right += 1 + numbers.Below(6)) {
      ASSERT_NO_FATAL_FAILURE(
        CheckMultiply(numbers.Next(left), numbers.Next(right)));
    }
  }
  for (const size_t size : {300, 511, 1025}) {
    ASSERT_NO_FATAL_FAILURE(
      CheckMultiply(numbers.Next(size), numbers.Next(size)));
    ASSERT_NO_FATAL_FAILURE(
      CheckMultiply(numbers.Next(size), numbers.Next(77)));
  }
}

TEST(LimbsTest, MultipliesNumbersWithEqualHalves) {
  Numbers numbers{2};
  for (size_t size = 28; size != 60; ++size) {
    auto left = numbers.Next(size);
    const auto low = size - size / 2;
    std::copy_n(left.begin(), size / 2, left.begin() + low);
    left[low - 1] = size % 2 == 0 ? left[low - 1] : 0;
    left.back() |= 1;
    left[size / 2 - 1] = left.back();
    ASSERT_NO_FATAL_FAILURE(CheckMultiply(left, numbers.Next(size)));
    ASSERT_NO_FATAL_FAILURE(CheckMultiply(left, left));
  }
}

TEST(LimbsTest, DividesNumbersOfEveryLength) {
  Numbers numbers{3};
  for (size_t size = 1; size != 130; ++size) {
    for (size_t extra = 0; extra < 260; extra += 1 + numbers.Below(12)) {
      const auto divisor = numbers.Next(size);
      auto number = numbers.Next(size + extra);
      if (IsLess(number, divisor)) {
        number = divisor;
      }
      ASSERT_NO_FATAL_FAILURE(CheckDivide(number, divisor));
    }
  }
}

TEST(LimbsTest, DividesNumbersNextToAMultipleOfTheDivisor) {
  Numbers numbers{4};
  for (size_t round = 0; round != 6000; ++round) {
    const size_t longest = round % 20 == 0 ? 200 : 8;
    const auto divisor = numbers.Next(1 + numbers.Below(longest));
    Limbs quotient(1 + numbers.Below(longest), ~uint64_t{0});
    if (round % 3 != 0) {
      quotient = numbers.Next(quotient.size());
    }
    ASSERT_NO_FATAL_FAILURE(CheckDivideAround(quotient, divisor));
  }
}

TEST(LimbsTest, DividesByOneLimbNextToAPowerOfTwo) {
  constexpr auto kDivisor = (uint64_t{1} << 63) + 12345;
  Numbers numbers{5};
  for (uint64_t back = 1; back != 2000; ++back) {
    const auto low = ~uint64_t{0} - (numbers.Below(back) << numbers.Below(50));
    ASSERT_NO_FATAL_FAILURE(CheckDivide({low, kDivisor - back}, {kDivisor}));
  }
}

TEST(LimbsTest, ConvertsToDecimalPartsAndBack) {
  Numbers numbers{6};
  limbs::DecimalConverter converter{nullptr};
  std::vector<size_t> sizes{500, 1000, 160, 161};
  for (size_t size = 1; size != 160; ++size) {
    sizes.push_back(size);
  }
  for (const auto size : sizes) {
    const auto number = numbers.Next(size);
    const auto count = limbs::DecimalParts(size);
    Limbs parts(count);
    auto rest = number;
    converter.Split(parts.data(), count, rest);
    ASSERT_EQ(DecimalPartsOf(number, count), parts) << size;
    for (const size_t zeros : {0, 1, 200}) {
      parts.resize(count + zeros);
      Limbs joined(parts.size());
      joined.resize(converter.Join(joined.data(), parts));
      ASSERT_EQ(number, joined) << size;
    }
  }
}

TEST(LimbsTest, ConvertsZeroAndTheLargestNumberOfAPartCount) {
  limbs::DecimalConverter converter{nullptr};
  Limbs nothing(100);
  Limbs parts(150, 1);
  converter.Split(parts.data(), parts.size(), nothing);
  ASSERT_EQ(Limbs(150), parts);
  ASSERT_EQ(0, converter.Join(nothing.data(), Limbs(100)));

  for (const size_t count : {1, 2, 39, 40, 64, 65, 200}) {
    Limbs nines(count, limbs::kDecimalBase - 1);
    Limbs number(count);
    number.resize(converter.Join(number.data(), nines));
    Limbs split(limbs::DecimalParts(number.size()));
    ASSERT_LE(count, split.size());
    converter.Split(split.data(), split.size(), number);
    nines.resize(split.size());
    ASSERT_EQ(nines, split);
  }
}

TEST(LimbsTest, CountsWithoutLeadingZeros) {
  ASSERT_EQ(0, limbs::Significant({}));
  ASSERT_EQ(0, limbs::Significant(Limbs{0, 0}));
  ASSERT_EQ(2, limbs::Significant(Limbs{0, 1, 0}));
}

}  // namespace
