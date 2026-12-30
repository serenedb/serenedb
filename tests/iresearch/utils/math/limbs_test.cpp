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
#include "iresearch/utils/math/transform.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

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

  Limbs NextParts(size_t count) {
    auto parts = Next(count);
    for (auto& part : parts) {
      part = part == ~uint64_t{0} ? limbs::kDecimalBase - 1
                                  : part % limbs::kDecimalBase;
    }
    parts.back() = std::max(parts.back(), uint64_t{1});
    return parts;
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

Limbs OfDecimalParts(const Limbs& parts) {
  Limbs number;
  for (const auto part : parts | std::views::reverse) {
    number = Product(number, Limbs{limbs::kDecimalBase});
    AddTo(number, Limbs{part});
    number.resize(limbs::Significant(number));
  }
  return number;
}

Limbs Split(limbs::DecimalConverter& converter, Limbs number) {
  Limbs parts(limbs::DecimalParts(number.size()), ~uint64_t{0});
  parts.resize(converter.Split(parts.data(), number));
  return parts;
}

Limbs Joined(limbs::DecimalConverter& converter, const Limbs& parts) {
  Limbs number(parts.size());
  number.resize(converter.Join(number.data(), parts));
  return number;
}

Limbs Multiplied(const Limbs& left, const Limbs& right) {
  irs::InterruptBudget budget{nullptr};
  Limbs room(limbs::MultiplyRoom(left.size() + right.size()));
  Limbs product(left.size() + right.size());
  limbs::Multiply(product.data(), left, right, room, budget);
  return product;
}

Limbs Transformed(const Limbs& left, const Limbs& right) {
  irs::InterruptBudget budget{nullptr};
  const limbs::Transform transform{left.size() + right.size()};
  Limbs room(transform.Room());
  Limbs product(left.size() + right.size());
  transform.Multiply(product.data(), left, right, room, budget);
  return product;
}

uint64_t Modulo(const Limbs& number, uint64_t modulus) {
  uint64_t rest = 0;
  for (const auto limb : number | std::views::reverse) {
    rest = absl::Uint128Low64(absl::MakeUint128(rest, limb) % modulus);
  }
  return rest;
}

void CheckMultiply(const Limbs& left, const Limbs& right) {
  ASSERT_EQ(Product(left, right), Multiplied(left, right))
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
  Limbs alone(quotient.size());
  by.Divide(alone.data(), nullptr, number, room, budget);
  ASSERT_EQ(quotient, alone) << number.size() << " by " << divisor.size();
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
  const Limbs minus_one(multiple.size(), ~uint64_t{0});
  auto above = multiple;
  AddTo(above, Limbs{1});
  auto below = multiple;
  AddTo(below, minus_one);
  auto last = below;
  AddTo(last, divisor);
  for (auto number : {multiple, above, below, last}) {
    number.resize(limbs::Significant(number));
    if (number.size() >= divisor.size()) {
      ASSERT_NO_FATAL_FAILURE(CheckDivide(number, divisor));
    }
  }
}

class LongNumberTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() final {
    if (GetParam() > _features.avx512) {
      GTEST_SKIP() << "not on this CPU";
    }
    irs::gCpuFeatures.avx512 = GetParam();
  }

  void TearDown() final { irs::gCpuFeatures = _features; }

 private:
  const irs::CpuFeatures _features = irs::gCpuFeatures;
};

INSTANTIATE_TEST_SUITE_P(Simd, LongNumberTest, ::testing::Bool(),
                         [](const auto& info) {
                           return info.param ? "Avx512" : "Baseline";
                         });

TEST(LimbsTest, MultipliesNumbersOfFixedLengths) {
  Numbers numbers{7};
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<1, 1>(numbers)));
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<2, 2>(numbers)));
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<4, 2>(numbers)));
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<4, 4>(numbers)));
  ASSERT_NO_FATAL_FAILURE((CheckFixedMultiply<8, 4>(numbers)));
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

TEST_P(LongNumberTest, MultipliesNumbersOfEveryLength) {
  Numbers numbers{1};
  for (size_t left = 1; left != 130; ++left) {
    for (size_t right = 1; right < 130; right += 1 + numbers.Below(6)) {
      ASSERT_NO_FATAL_FAILURE(
        CheckMultiply(numbers.Next(left), numbers.Next(right)));
    }
  }
  for (const size_t size : {150, 157, 160, 200, 300, 511, 1025}) {
    for (const size_t other : {size_t{5}, size_t{77}, size_t{140}, size}) {
      ASSERT_NO_FATAL_FAILURE(
        CheckMultiply(numbers.Next(size), numbers.Next(other)));
    }
  }
}

TEST_P(LongNumberTest, TransformsNumbersOfEveryLength) {
  Numbers numbers{2};
  for (size_t size = 2; size != 600; ++size) {
    const auto left = numbers.Next(1 + numbers.Below(size - 1));
    const auto right = numbers.Next(size - left.size());
    ASSERT_EQ(Product(left, right), Transformed(left, right))
      << left.size() << " by " << right.size();
  }
}

TEST_P(LongNumberTest, MultipliesVeryLongNumbers) {
  constexpr uint64_t kModulus = ~uint64_t{0} - 58;
  Numbers numbers{9};
  for (const size_t size : {1200, 2100, 4200, 5000, 9000, 40'000, 170'000}) {
    for (const size_t other : {size / 8, size}) {
      const auto left = numbers.Next(size);
      const auto right = numbers.Next(other);
      const auto expected = absl::uint128{Modulo(left, kModulus)} *
                            Modulo(right, kModulus) % kModulus;
      ASSERT_EQ(absl::Uint128Low64(expected),
                Modulo(Multiplied(left, right), kModulus))
        << size << " by " << other;
    }
  }
}

TEST_P(LongNumberTest, TransformsTheLargestNumbers) {
  constexpr size_t kPoints = size_t{1} << 21;
  for (const size_t size : {40, 64, 80, 128, 640, 1024, 1280, 2048}) {
    const Limbs largest(size / 2, ~uint64_t{0});
    ASSERT_EQ(Product(largest, largest), Transformed(largest, largest)) << size;
  }
  for (const auto size : {kPoints / 16 * 5, kPoints / 8 * 5, kPoints}) {
    for (const auto right : {size / 2, size / 5}) {
      const auto left = size - right;
      Limbs expected(size, ~uint64_t{0});
      std::fill_n(expected.begin(), right, 0);
      --expected[left];
      ++expected[0];
      ASSERT_TRUE(expected == Transformed(Limbs(left, ~uint64_t{0}),
                                          Limbs(right, ~uint64_t{0})))
        << left << " by " << right;
    }
  }
}

TEST_P(LongNumberTest, DividesNumbersOfEveryLength) {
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

TEST_P(LongNumberTest, DividesNumbersNextToAMultipleOfTheDivisor) {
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
  for (const size_t quotient : {1, 2, 19, 63, 64, 100, 200}) {
    for (const size_t divisor : {1, 2, 3, 20, 64, 65, 130, 300}) {
      ASSERT_NO_FATAL_FAILURE(CheckDivideAround(Limbs(quotient, ~uint64_t{0}),
                                                Limbs(divisor, ~uint64_t{0})));
    }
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

TEST_P(LongNumberTest, ConvertsToDecimalPartsAndBack) {
  Numbers numbers{6};
  limbs::DecimalConverter converter{nullptr};
  std::vector<size_t> sizes{500, 1000, 6000, 20'000, 160, 161};
  for (size_t size = 1; size != 160; ++size) {
    sizes.push_back(size);
  }
  for (const auto size : sizes) {
    const auto number = numbers.Next(size);
    auto parts = Split(converter, number);
    ASSERT_NE(0, parts.back()) << size;
    ASSERT_GT(limbs::kDecimalBase, std::ranges::max(parts)) << size;
    if (size <= 1000) {
      ASSERT_EQ(number, OfDecimalParts(parts)) << size;
    }
    for (const size_t zeros : {0, 1, 200}) {
      parts.resize(parts.size() + zeros);
      ASSERT_EQ(number, Joined(converter, parts)) << size;
    }
  }
}

TEST_P(LongNumberTest, ConvertsRunsOfZerosAndNines) {
  Numbers numbers{10};
  limbs::DecimalConverter converter{nullptr};
  for (size_t count = 1; count != 140; ++count) {
    std::vector<Limbs> all{Limbs(count, limbs::kDecimalBase - 1), Limbs(count)};
    all.back().back() = 1;
    for (int round = 0; round != 20; ++round) {
      all.push_back(numbers.NextParts(count));
    }
    for (const auto& parts : all) {
      const auto number = OfDecimalParts(parts);
      ASSERT_EQ(parts, Split(converter, number)) << count;
      ASSERT_EQ(number, Joined(converter, parts)) << count;
    }
  }
  ASSERT_EQ(Limbs{}, Split(converter, Limbs(100)));
  ASSERT_EQ(Limbs{}, Joined(converter, Limbs(100)));
}

TEST(LimbsTest, CountsWithoutLeadingZeros) {
  ASSERT_EQ(0, limbs::Significant({}));
  ASSERT_EQ(0, limbs::Significant(Limbs{0, 0}));
  ASSERT_EQ(2, limbs::Significant(Limbs{0, 1, 0}));
}

}  // namespace
