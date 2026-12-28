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

#include <gtest/gtest.h>

#include <limits>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/uhugeint.hpp"

namespace {

using duckdb::Hugeint;
using duckdb::hugeint_t;
using duckdb::kPowersOfTen;
using duckdb::Uhugeint;
using duckdb::uhugeint_t;

hugeint_t Repeated(int digit, int count) {
  hugeint_t value{0};
  for (int i = 0; i < count; ++i) {
    value = value * hugeint_t{10} + hugeint_t{digit};
  }
  return value;
}

TEST(hugeint_test, converts_to_the_nearest_double) {
  const auto check = [](hugeint_t value, double expected) {
    EXPECT_EQ(Hugeint::Cast<double>(value), expected);
    EXPECT_EQ(Hugeint::Cast<double>(-value), -expected);
    EXPECT_EQ(Uhugeint::Cast<double>(uhugeint_t{value}), expected);
  };
  check(0, 0);
  check(1, 1);
  check((int64_t{1} << 53) + 1, 0x1p53);
  check(Repeated(3, 20), 3.333333333333333e19);
  check(kPowersOfTen<hugeint_t>[23] + hugeint_t{1}, 1.0000000000000001e23);
  check(Repeated(2, 36), 2.2222222222222223e35);
  check(Repeated(1, 37), 1.1111111111111112e36);
  EXPECT_EQ(
    Uhugeint::Cast<double>(duckdb::NumericLimits<uhugeint_t>::Maximum()),
    0x1p128);
}

TEST(hugeint_test, converts_to_the_nearest_float) {
  const auto value = hugeint_t::FromInt128((absl::int128{1} << 90) +
                                           (absl::int128{1} << 66) + 1);
  EXPECT_EQ(Hugeint::Cast<float>(value), 0x1.000002p90f);
  EXPECT_EQ(Uhugeint::Cast<float>(uhugeint_t{value}), 0x1.000002p90f);
}

TEST(hugeint_test, reads_floating_point_numbers) {
  hugeint_t value;
  uhugeint_t magnitude;
  EXPECT_TRUE(Hugeint::TryConvert(1e30, value));
  EXPECT_EQ(
    value, hugeint_t::FromInt128(
             absl::int128{1000000000000000019} * 1000000000000 + 884624838656));
  EXPECT_TRUE(Hugeint::TryConvert(-1.9, value));
  EXPECT_EQ(value, hugeint_t{-1});
  EXPECT_TRUE(Hugeint::TryConvert(-0x1p100f, value));
  EXPECT_EQ(value, hugeint_t::FromInt128(-(absl::int128{1} << 100)));
  EXPECT_TRUE(Uhugeint::TryConvert(0x1p127, magnitude));
  EXPECT_EQ(magnitude, uhugeint_t::FromUint128(absl::uint128{1} << 127));
  const auto infinity = std::numeric_limits<double>::infinity();
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  for (const double given : {0x1p127, -0x1p127, infinity, -infinity, nan}) {
    EXPECT_FALSE(Hugeint::TryConvert(given, value)) << given;
  }
  for (const double given : {0x1p128, -1.0, infinity, nan}) {
    EXPECT_FALSE(Uhugeint::TryConvert(given, magnitude)) << given;
  }
}

template<typename T>
void KeepsItsRange() {
  using Limits = std::numeric_limits<T>;
  T value;
  for (const T bound : {Limits::min(), Limits::max(), T{0}, T{1}}) {
    const auto wide = Hugeint::Convert(bound);
    ASSERT_TRUE(Hugeint::TryCast(wide, value));
    EXPECT_EQ(value, bound);
    if (bound >= 0) {
      ASSERT_TRUE(Uhugeint::TryCast(Uhugeint::Convert(bound), value));
      EXPECT_EQ(value, bound);
    }
  }
  const hugeint_t one{1};
  EXPECT_FALSE(Hugeint::TryCast(Hugeint::Convert(Limits::min()) - one, value));
  EXPECT_FALSE(Hugeint::TryCast(Hugeint::Convert(Limits::max()) + one, value));
  EXPECT_FALSE(Uhugeint::TryCast(
    uhugeint_t{Hugeint::Convert(Limits::max()) + one}, value));
  EXPECT_FALSE(
    Hugeint::TryCast(duckdb::NumericLimits<hugeint_t>::Minimum(), value));
}

TEST(hugeint_test, integers_keep_their_range) {
  KeepsItsRange<int8_t>();
  KeepsItsRange<int16_t>();
  KeepsItsRange<int32_t>();
  KeepsItsRange<int64_t>();
  KeepsItsRange<uint8_t>();
  KeepsItsRange<uint16_t>();
  KeepsItsRange<uint32_t>();
  KeepsItsRange<uint64_t>();
  uhugeint_t magnitude;
  EXPECT_FALSE(Hugeint::TryCast(hugeint_t{-1}, magnitude));
  EXPECT_FALSE(Uhugeint::TryConvert(int8_t{-1}, magnitude));
  hugeint_t value;
  EXPECT_FALSE(
    Uhugeint::TryCast(duckdb::NumericLimits<uhugeint_t>::Maximum(), value));
}

template<typename T>
void HoldsEveryPower() {
  const auto& powers = kPowersOfTen<T>;
  EXPECT_EQ(powers.size(), duckdb::NumericLimits<T>::Digits());
  EXPECT_EQ(powers[0], T{1});
  for (size_t i = 1; i < powers.size(); ++i) {
    EXPECT_EQ(powers[i] / powers[i - 1], T{10}) << i;
    EXPECT_EQ(powers[i] % powers[i - 1], T{0}) << i;
  }
}

TEST(hugeint_test, powers_of_ten) {
  HoldsEveryPower<int8_t>();
  HoldsEveryPower<int16_t>();
  HoldsEveryPower<int32_t>();
  HoldsEveryPower<int64_t>();
  HoldsEveryPower<uint64_t>();
  HoldsEveryPower<hugeint_t>();
  HoldsEveryPower<uhugeint_t>();
  EXPECT_EQ(kPowersOfTen<double>[22], 1e22);
  EXPECT_EQ(kPowersOfTen<double>[23], 1e23);
  EXPECT_EQ(kPowersOfTen<double>[38], 1e38);
}

}  // namespace
