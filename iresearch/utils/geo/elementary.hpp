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

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numbers>

#include "iresearch/utils/compiler.hpp"

namespace irs::geo {

inline constexpr double kRadian = std::numbers::pi / 180;

IRS_FORCE_INLINE constexpr double Square(double x) noexcept { return x * x; }

template<size_t N>
IRS_FORCE_INLINE constexpr double Polynomial(
  double x, const std::array<double, N>& constant_first) noexcept {
  if constexpr (N == 1) {
    return constant_first[0];
  } else {
    std::array<double, (N + 1) / 2> pairs;
    for (size_t at = 0; at != N / 2; ++at) {
      pairs[at] = constant_first[2 * at] + constant_first[2 * at + 1] * x;
    }
    if constexpr (N % 2 != 0) {
      pairs[N / 2] = constant_first[N - 1];
    }
    return Polynomial(x * x, pairs);
  }
}

namespace detail {

struct Nearest {
  IRS_FORCE_INLINE explicit Nearest(double number) noexcept {
    constexpr double kRounding = 0x1.8p52;
    const auto rounded = number + kRounding;
    whole = rounded - kRounding;
    bits = std::bit_cast<uint64_t>(rounded);
  }

  double whole;
  uint64_t bits;
};

inline constexpr int kFractionBits = 52;
inline constexpr int kExponentBias = 1023;
inline constexpr double kLn2High = 0x1.62e42fefa0000p-1;
inline constexpr double kLn2Low = 0x1.cf79abc9e3b3ap-40;

}  // namespace detail

struct Turn {
  Turn() = default;
  IRS_FORCE_INLINE Turn(double sin, double cos) noexcept : sin{sin}, cos{cos} {}

  IRS_FORCE_INLINE explicit Turn(double radians) noexcept {
    constexpr double kPerRadian = 2 * std::numbers::inv_pi;
    constexpr double kQuarterHigh = 0x1.921fb54400000p+0;
    constexpr double kQuarterLow = 0x1.0b4611a626331p-34;
    const detail::Nearest quarters{radians * kPerRadian};
    *this = Beyond(quarters, (radians - quarters.whole * kQuarterHigh) -
                               quarters.whole * kQuarterLow);
  }

  IRS_FORCE_INLINE static Turn OfDegrees(double degrees) noexcept {
    constexpr double kQuarter = 90;
    const detail::Nearest quarters{degrees / kQuarter};
    return Beyond(quarters, (degrees - quarters.whole * kQuarter) * kRadian);
  }

  double Degrees() const noexcept;

  double sin;
  double cos;

 private:
  IRS_FORCE_INLINE static Turn Beyond(const detail::Nearest& quarters,
                                      double rest) noexcept {
    constexpr std::array kSine = {
      -0x1.5555555555555p-3, 0x1.1111111110bb3p-7,   -0x1.a01a019e83e31p-13,
      0x1.71de3796c9c0ep-19, -0x1.ae600b3db96e7p-26, 0x1.5e0b2d1aac9d5p-33,
    };
    constexpr std::array kCosine = {
      0x1.5555555555555p-5,   -0x1.6c16c16c16967p-10, 0x1.a01a019f4ec90p-16,
      -0x1.27e4fa17f65dap-22, 0x1.1eeb69037a8f3p-29,  -0x1.907db46c8b3e8p-37,
    };
    const auto squared = rest * rest;
    const auto half = squared / 2;
    const auto nearly = 1 - half;
    const auto sin = rest + rest * squared * Polynomial(squared, kSine);
    const auto cos =
      nearly + (((1 - nearly) - half) +
                squared * squared * Polynomial(squared, kCosine));
    const bool is_odd = (quarters.bits & 1) != 0;
    return {Signed(is_odd ? cos : sin, quarters.bits) + 0.0,
            Signed(is_odd ? sin : cos, quarters.bits + 1) + 0.0};
  }

  IRS_FORCE_INLINE static double Signed(double value,
                                        uint64_t quarters) noexcept {
    return std::bit_cast<double>(std::bit_cast<uint64_t>(value) ^
                                 ((quarters & 2) << 62));
  }
};

IRS_FORCE_INLINE inline double Arctangent(double y, double x) noexcept {
  constexpr double kPi = std::numbers::pi;
  constexpr double kPiLow = 0x1.1a62633145c07p-53;
  constexpr double kNarrow = std::numbers::sqrt2 - 1;
  constexpr std::array kTerms = {
    -0x1.5555555555555p-2, 0x1.9999999999957p-3,  -0x1.249249248dbaep-3,
    0x1.c71c71c32f341p-4,  -0x1.745d1665ac6dcp-4, 0x1.3b1393ab7bf36p-4,
    -0x1.110e95e622faep-4, 0x1.e19b4114f2660p-5,  -0x1.ac82ccae32635p-5,
    0x1.75018047dd845p-5,  -0x1.1b8b2ef07a584p-5, 0x1.0b8c9f379289cp-6,
  };
  const auto along = std::abs(x);
  const auto up = std::abs(y);
  const bool is_flat = up <= kNarrow * along;
  const bool is_steep = along < kNarrow * up;
  const auto above = is_flat ? up : is_steep ? -along : up - along;
  const auto below = is_flat ? along : is_steep ? up : up + along;
  const auto tangent = above / (below == 0 ? 1 : below);
  const auto squared = tangent * tangent;
  const auto halves = is_flat ? 0.0 : is_steep ? 0.5 : 0.25;
  const auto angle =
    halves * kPi + (tangent + (tangent * squared * Polynomial(squared, kTerms) +
                               halves * kPiLow));
  return std::copysign(x < 0 ? kPi - (angle - kPiLow) : angle, y);
}

inline double Turn::Degrees() const noexcept {
  const bool is_steep = std::abs(sin) > std::abs(cos);
  const auto y = is_steep ? cos : sin;
  const auto x = is_steep ? sin : cos;
  const auto angle = Arctangent(y, std::abs(x)) / kRadian;
  if (is_steep) {
    return std::signbit(x) ? -90 + angle : 90 - angle;
  }
  return std::signbit(x) ? std::copysign(180, y) - angle : angle;
}

IRS_FORCE_INLINE inline double Logarithm(double x, double lost = 0) noexcept {
  constexpr auto kOne = std::bit_cast<uint64_t>(1.0);
  constexpr auto kRootOfHalf = std::bit_cast<uint64_t>(std::numbers::sqrt2 / 2);
  constexpr uint64_t kFraction = (uint64_t{1} << detail::kFractionBits) - 1;
  constexpr double kWhole = 0x1p52;
  constexpr std::array kTerms = {
    0x1.5555555555555p-1, 0x1.9999999999a39p-2, 0x1.249249247694ap-2,
    0x1.c71c7201b280bp-3, 0x1.745cf8e2a0693p-3, 0x1.3b1c3bf61d110p-3,
    0x1.0fbdf27fbfca1p-3, 0x1.0c09ce6dcf431p-3,
  };
  const auto bits = std::bit_cast<uint64_t>(x) + (kOne - kRootOfHalf);
  const auto exponent = std::bit_cast<double>((bits >> detail::kFractionBits) |
                                              std::bit_cast<uint64_t>(kWhole)) -
                        (kWhole + detail::kExponentBias);
  const auto fraction =
    std::bit_cast<double>((bits & kFraction) + kRootOfHalf) - 1;
  const auto part = fraction / (2 + fraction);
  const auto squared = part * part;
  const auto half = fraction * fraction / 2;
  const auto rest = part * (half + squared * Polynomial(squared, kTerms)) +
                    (exponent * detail::kLn2Low + lost);
  return exponent * detail::kLn2High - ((half - rest) - fraction);
}

namespace detail {

struct Power {
  IRS_FORCE_INLINE explicit Power(double exponent) noexcept {
    constexpr double kMost = 709;
    constexpr double kLeast = -708;
    constexpr std::array kTerms = {
      0x1.0000000000000p-1,  0x1.5555555555557p-3,  0x1.5555555555558p-5,
      0x1.11111111100dfp-7,  0x1.6c16c16c15204p-10, 0x1.a01a01abe6558p-13,
      0x1.a01a01acf8a0dp-16, 0x1.71de0236f0bbap-19, 0x1.27e4ccd24d244p-22,
      0x1.af4dde3acfd15p-26, 0x1.1f8b464b8f15cp-29,
    };
    const auto within = std::max(std::min(exponent, kMost), kLeast);
    const Nearest doublings{within * std::numbers::log2e};
    const auto small =
      (within - doublings.whole * kLn2High) - doublings.whole * kLn2Low;
    rest = small + small * small * Polynomial(small, kTerms);
    whole =
      std::bit_cast<double>((doublings.bits + kExponentBias) << kFractionBits);
  }

  double rest;
  double whole;
};

}  // namespace detail

IRS_FORCE_INLINE inline double Exponential(double x) noexcept {
  const detail::Power power{x};
  return power.whole + power.whole * power.rest;
}

IRS_FORCE_INLINE inline double HyperbolicSine(double x) noexcept {
  const detail::Power power{std::abs(x)};
  const auto grown = power.whole * power.rest + (power.whole - 1);
  return std::copysign((grown + grown / (1 + grown)) / 2, x);
}

IRS_FORCE_INLINE inline double HyperbolicArcsine(double x) noexcept {
  const auto size = std::abs(x);
  const auto grown = size + size * size / (1 + std::sqrt(1 + size * size));
  const auto sum = 1 + grown;
  const auto lost = grown < 1 ? grown - (sum - 1) : 1 - (sum - grown);
  return std::copysign(Logarithm(sum, lost / sum), x);
}

}  // namespace irs::geo
