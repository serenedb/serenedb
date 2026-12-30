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

#include <cmath>
#include <limits>
#include <numbers>
#include <random>

#include "iresearch/utils/geo/elementary.hpp"

namespace {

using irs::geo::Arctangent;
using irs::geo::Exponential;
using irs::geo::HyperbolicArcsine;
using irs::geo::HyperbolicSine;
using irs::geo::Logarithm;
using irs::geo::Turn;

constexpr int kRounds = 200000;
constexpr double kTurnSlack = 5e-16;

class Numbers {
 public:
  double Between(double from, double to) {
    return std::uniform_real_distribution<double>{from, to}(_random);
  }

  double OfSize(double least, double most) {
    const auto size = std::pow(10, Between(least, most));
    return Between(-1, 1) < 0 ? -size : size;
  }

 private:
  std::mt19937_64 _random{17};
};

void ExpectClose(double actual, double expected, double input) {
  constexpr double kSlack = 4 * std::numeric_limits<double>::epsilon();
  ASSERT_NEAR(actual, expected, kSlack * std::abs(expected)) << input;
}

}  // namespace

TEST(ElementaryTests, TurnsHaveTheirSineAndCosine) {
  Numbers numbers;
  for (int round = 0; round != kRounds; ++round) {
    const auto radians = numbers.Between(-10, 10);
    const Turn turn{radians};
    ASSERT_NEAR(turn.sin, std::sin(radians), kTurnSlack) << radians;
    ASSERT_NEAR(turn.cos, std::cos(radians), kTurnSlack) << radians;
    const auto small = numbers.OfSize(-300, -1);
    ExpectClose(Turn{small}.sin, std::sin(small), small);
    const auto degrees = numbers.Between(-180, 180);
    const auto same = Turn::OfDegrees(degrees);
    ASSERT_NEAR(same.sin, std::sin(degrees * irs::geo::kRadian), kTurnSlack);
    ASSERT_NEAR(same.cos, std::cos(degrees * irs::geo::kRadian), kTurnSlack);
    ASSERT_NEAR(same.Degrees(), degrees, 5e-14);
  }
}

TEST(ElementaryTests, QuartersOfATurnAreExact) {
  const auto expect = [](double degrees, double sin, double cos) {
    const auto turn = Turn::OfDegrees(degrees);
    EXPECT_EQ(turn.sin, sin) << degrees;
    EXPECT_EQ(turn.cos, cos) << degrees;
    EXPECT_FALSE(turn.sin == 0 && std::signbit(turn.sin)) << degrees;
    EXPECT_FALSE(turn.cos == 0 && std::signbit(turn.cos)) << degrees;
  };
  expect(0, 0, 1);
  expect(-0.0, 0, 1);
  expect(90, 1, 0);
  expect(-90, -1, 0);
  expect(180, 0, -1);
  expect(-180, 0, -1);
  expect(270, -1, 0);
  expect(360, 0, 1);
  EXPECT_TRUE(std::isnan(Turn{std::nan("")}.sin));
}

TEST(ElementaryTests, ArctangentsOfEveryQuarter) {
  Numbers numbers;
  for (int round = 0; round != kRounds; ++round) {
    const auto y = numbers.OfSize(-9, 9);
    const auto x = numbers.OfSize(-9, 9);
    ExpectClose(Arctangent(y, x), std::atan2(y, x), y / x);
  }
  const auto infinity = std::numeric_limits<double>::infinity();
  EXPECT_EQ(Arctangent(0, 1), 0);
  EXPECT_EQ(Arctangent(0, 0), 0);
  EXPECT_EQ(Arctangent(0, -1), std::numbers::pi);
  EXPECT_EQ(Arctangent(-0.0, -1), -std::numbers::pi);
  EXPECT_EQ(Arctangent(1, 0), std::numbers::pi / 2);
  EXPECT_EQ(Arctangent(-1, 0), -std::numbers::pi / 2);
  EXPECT_EQ(Arctangent(infinity, 1), std::numbers::pi / 2);
  EXPECT_EQ(Arctangent(1, infinity), 0);
}

TEST(ElementaryTests, LogarithmsAndExponentials) {
  Numbers numbers;
  for (int round = 0; round != kRounds; ++round) {
    const auto large = std::abs(numbers.OfSize(-300, 300));
    ExpectClose(Logarithm(large), std::log(large), large);
    const auto near_one = numbers.Between(0.5, 2);
    ExpectClose(Logarithm(near_one), std::log(near_one), near_one);
    const auto exponent = numbers.Between(-700, 700);
    ExpectClose(Exponential(exponent), std::exp(exponent), exponent);
    const auto x = numbers.OfSize(-12, 2.8);
    ExpectClose(HyperbolicSine(x), std::sinh(x), x);
    const auto any = numbers.OfSize(-12, 16);
    ExpectClose(HyperbolicArcsine(any), std::asinh(any), any);
  }
  EXPECT_EQ(Logarithm(1), 0);
  EXPECT_EQ(Exponential(0), 1);
  EXPECT_EQ(HyperbolicSine(0), 0);
  EXPECT_EQ(HyperbolicArcsine(0), 0);
  EXPECT_GT(HyperbolicSine(1e6), 1e307);
  EXPECT_LT(HyperbolicSine(-1e6), -1e307);
  EXPECT_LT(Exponential(-1e6), 1e-307);
}
