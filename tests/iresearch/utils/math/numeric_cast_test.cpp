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

#include <absl/cleanup/cleanup.h>

#include <cfenv>
#include <cmath>
#include <cstdint>
#include <limits>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::InternalException;
using duckdb::NumericCast;
using duckdb::RoundToNearestEven;

TEST(NumericCastTest, NarrowingAndSignednessBoundaries) {
  constexpr auto kMaxUnsigned = std::numeric_limits<uint8_t>::max();
  constexpr auto kMaxSigned = std::numeric_limits<int8_t>::max();
  constexpr auto kMinSigned = std::numeric_limits<int8_t>::min();
  EXPECT_EQ(NumericCast<uint16_t>(kMaxUnsigned), kMaxUnsigned);
  EXPECT_EQ(NumericCast<uint16_t>(uint8_t{0}), 0);
  EXPECT_EQ(NumericCast<uint8_t>(uint16_t{kMaxUnsigned}), kMaxUnsigned);
  EXPECT_THROW(NumericCast<uint8_t>(uint16_t{kMaxUnsigned + 1}),
               InternalException);

  EXPECT_EQ(NumericCast<int16_t>(kMaxSigned), kMaxSigned);
  EXPECT_EQ(NumericCast<int16_t>(kMinSigned), kMinSigned);
  EXPECT_EQ(NumericCast<int8_t>(int16_t{kMaxSigned}), kMaxSigned);
  EXPECT_THROW(NumericCast<int8_t>(int16_t{kMaxSigned + 1}), InternalException);
  EXPECT_THROW(NumericCast<int8_t>(int16_t{kMinSigned - 1}), InternalException);

  EXPECT_EQ(NumericCast<int8_t>(uint8_t{kMaxSigned}), kMaxSigned);
  EXPECT_EQ(NumericCast<int8_t>(uint8_t{0}), 0);
  EXPECT_THROW(NumericCast<int8_t>(kMaxUnsigned), InternalException);
  EXPECT_EQ(NumericCast<uint8_t>(kMaxSigned), kMaxSigned);
  EXPECT_THROW(NumericCast<uint8_t>(kMinSigned), InternalException);

  EXPECT_THROW(NumericCast<uint64_t>(int8_t{-1}), InternalException);
  EXPECT_THROW(NumericCast<uint64_t>(int16_t{-1}), InternalException);
  EXPECT_THROW(NumericCast<uint64_t>(int32_t{-1}), InternalException);
  EXPECT_THROW(NumericCast<uint64_t>(int64_t{-1}), InternalException);

  constexpr auto kMax = std::numeric_limits<uint64_t>::max();
  EXPECT_THROW(NumericCast<int64_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<int32_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<uint32_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<int16_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<uint16_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<int8_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<uint8_t>(kMax), InternalException);
}

TEST(NumericCastTest, NearestEvenIgnoresHardwareRoundingMode) {
  struct Case {
    double input;
    double expected;
  };
  constexpr Case kCases[] = {
    {0, 0},    {1, 1},    {0.5, 0},   {1.5, 2},    {2.5, 2},    {3.5, 4},
    {4.5, 4},  {-0.5, 0}, {-1.5, -2}, {-2.5, -2},  {-3.5, -4},  {2.25, 2},
    {2.75, 3}, {3.25, 3}, {3.75, 4},  {-2.25, -2}, {-2.75, -3},
  };
  const auto original = std::fegetround();
  absl::Cleanup restore = [original] {
    EXPECT_EQ(std::fesetround(original), 0);
  };
  for (const auto mode :
       {FE_TONEAREST, FE_DOWNWARD, FE_UPWARD, FE_TOWARDZERO}) {
    SCOPED_TRACE(mode);
    ASSERT_EQ(std::fesetround(mode), 0);
    ASSERT_EQ(std::fegetround(), mode);
    for (const auto& [input, expected] : kCases) {
      volatile double wide = input;
      volatile float narrow = static_cast<float>(input);
      EXPECT_EQ(RoundToNearestEven(wide), expected) << input;
      EXPECT_EQ(RoundToNearestEven(narrow), static_cast<float>(expected))
        << input;
    }
  }
}

TEST(NumericCastTest, NearestEvenPreservesSignedZero) {
  const auto check = [](auto input) {
    const auto rounded = RoundToNearestEven(input);
    EXPECT_EQ(rounded, 0) << input;
    EXPECT_EQ(std::signbit(rounded), std::signbit(input)) << input;
  };
  for (const auto value : {-0.0, -0.4, -0.5, 0.0, 0.5}) {
    check(value);
    check(static_cast<float>(value));
  }
}

TEST(NumericCastTest, NearestEvenPreservesNonFiniteValues) {
  const auto check = []<typename T> {
    constexpr auto kInfinity = std::numeric_limits<T>::infinity();
    EXPECT_EQ(RoundToNearestEven(kInfinity), kInfinity);
    EXPECT_EQ(RoundToNearestEven(-kInfinity), -kInfinity);
    EXPECT_TRUE(
      std::isnan(RoundToNearestEven(std::numeric_limits<T>::quiet_NaN())));
  };
  check.operator()<float>();
  check.operator()<double>();
}

}  // namespace
