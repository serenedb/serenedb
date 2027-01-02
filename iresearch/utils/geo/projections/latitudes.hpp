////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2025 Javier Jimenez Shaw
/// Copyright 2023-2025 Charles Karney
///
/// Ported from PROJ, licensed under the MIT License, the text of which is in
/// resources/licenses/proj/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numbers>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

inline double DegreesPerUnit(double radians) noexcept {
  constexpr double kGrad = 0.9;
  constexpr double kClose = 1e-8;
  const auto degrees = radians / kRadian;
  if (std::abs(degrees - 1) < kClose) {
    return 1;
  }
  return std::abs(degrees / kGrad - 1) < kClose ? kGrad : degrees;
}
inline constexpr double kHalfPi = std::numbers::pi / 2;
inline constexpr double kQuarterPi = std::numbers::pi / 4;
inline constexpr double kNoPlace = std::numeric_limits<double>::quiet_NaN();

IRS_FORCE_INLINE inline double Limited(double value, double most) noexcept {
  return std::max(std::min(value, most), -most);
}

IRS_FORCE_INLINE inline double Arcsine(double sin) noexcept {
  const auto limited = Limited(sin, 1);
  return Arctangent(limited, std::sqrt((1 - limited) * (1 + limited)));
}

IRS_FORCE_INLINE inline double ArcsineWithin(double sin) noexcept {
  constexpr double kMost = 1 + 1e-13;
  return std::abs(sin) <= kMost ? Arcsine(sin) : kNoPlace;
}

IRS_FORCE_INLINE inline double TurnBetween(double x, double width, double from,
                                           double to) noexcept {
  constexpr double kSlack = 1e-7;
  constexpr double kPole = 1e-15;
  const auto turn = width > kPole ? x / width : 0;
  const bool is_there = x >= from * width - kSlack && x <= to * width + kSlack;
  return is_there ? std::max(std::min(turn, to), from) : kNoPlace;
}

IRS_FORCE_INLINE inline double TurnAt(double x, double width) noexcept {
  return TurnBetween(x, width, -std::numbers::pi, std::numbers::pi);
}

inline double MinusSine(double angle) noexcept {
  constexpr double kSmall = 0.5;
  constexpr int kLastPower = 16;
  if (std::abs(angle) >= kSmall) {
    return angle - std::sin(angle);
  }
  const auto squared = angle * angle;
  double sum = 1;
  for (int power = kLastPower; power != 2; power -= 2) {
    sum = 1 - squared / (power * (power + 1)) * sum;
  }
  return angle * squared / 6 * sum;
}

inline double ShortOfPole(double latitude) noexcept {
  return 2 * Square(std::sin((kHalfPi - std::abs(latitude)) / 2));
}

inline double Arccosine(double cos) noexcept {
  return std::acos(Limited(cos, 1));
}

class LatitudeSeries {
 public:
  enum class Way : uint8_t {
    GeographicToRectifying,
    RectifyingToGeographic,
    ConformalToGeographic,
    ConformalToRectifying,
    RectifyingToConformal,
    GeographicToAuthalic,
    AuthalicToGeographic,
  };

  LatitudeSeries(Way way, double flattening) noexcept;

  IRS_FORCE_INLINE double At(const Turn& angle) const noexcept {
    const auto twice = 2 * (angle.cos - angle.sin) * (angle.cos + angle.sin);
    double sum = 0;
    double before = 0;
    for (size_t at = _terms.size(); at-- != 0;) {
      const auto next = twice * sum - before + _terms[at];
      before = sum;
      sum = next;
    }
    return 2 * angle.sin * angle.cos * sum;
  }

  IRS_FORCE_INLINE Point At(double sin, double cos, double sinh,
                            double cosh) const noexcept {
    const Turn twice{2 * sin * cos, (cos - sin) * (cos + sin)};
    const auto sinh2 = 2 * sinh * cosh;
    const auto cosh2 = 1 + 2 * sinh * sinh;
    const auto real = 2 * twice.cos * cosh2;
    const auto imaginary = -2 * twice.sin * sinh2;
    double x = 0;
    double y = 0;
    double x_before = 0;
    double y_before = 0;
    for (size_t at = _terms.size(); at-- != 0;) {
      const auto x_next = real * x - imaginary * y - x_before + _terms[at];
      const auto y_next = real * y + imaginary * x - y_before;
      x_before = x;
      y_before = y;
      x = x_next;
      y = y_next;
    }
    const auto along = twice.sin * cosh2;
    const auto across = twice.cos * sinh2;
    return {along * x - across * y, along * y + across * x};
  }

 private:
  std::array<double, 6> _terms;
};

class Figure {
 public:
  explicit Figure(double flattening) noexcept;

  bool IsSphere() const noexcept { return _e2 == 0; }
  double Eccentricity() const noexcept { return _e; }
  double SquaredEccentricity() const noexcept { return _e2; }

  IRS_FORCE_INLINE double NormalRadius(double sin) const noexcept {
    return 1 / std::sqrt(1 - _e2 * sin * sin);
  }

  double MeridianRadius(double sin) const noexcept {
    const auto normal = NormalRadius(sin);
    return (1 - _e2) * normal * normal * normal;
  }

  IRS_FORCE_INLINE double ParallelRadius(const Turn& latitude) const noexcept {
    return latitude.cos * NormalRadius(latitude.sin);
  }

  IRS_FORCE_INLINE double ConformalTangent(
    const Turn& latitude) const noexcept {
    const auto shift =
      latitude.sin * Polynomial(latitude.sin * latitude.sin, _shift);
    return (latitude.sin * std::sqrt(1 + shift * shift) - shift) / latitude.cos;
  }

  IRS_FORCE_INLINE double LatitudeOfConformal(double tan) const noexcept {
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    return Arctangent(tan, 1) + _conformal.At({tan * cos, cos});
  }

  IRS_FORCE_INLINE double Shrinking(const Turn& latitude) const noexcept {
    const auto tan = ConformalTangent(latitude);
    const auto grown = std::sqrt(1 + tan * tan) + std::abs(tan);
    return tan > 0 ? 1 / grown : grown;
  }

  IRS_FORCE_INLINE double LatitudeOfShrinking(double shrinking) const noexcept {
    constexpr double kLeast = 1e-20;
    const auto shrunk = std::max(shrinking, kLeast);
    return LatitudeOfConformal((1 / shrunk - shrunk) / 2);
  }

  double Authalic(double sin) const noexcept {
    return _e == 0 ? 2 * sin
                   : (1 - _e2) * (sin / (1 - _e2 * sin * sin) +
                                  std::atanh(_e * sin) / _e);
  }

  double PolarAuthalic() const noexcept { return _polar; }

  IRS_FORCE_INLINE double AuthalicLatitude(double latitude) const noexcept {
    return latitude + _to_authalic.At(Turn{latitude});
  }

  IRS_FORCE_INLINE double AuthalicAt(double latitude) const noexcept {
    return _polar * Turn{AuthalicLatitude(latitude)}.sin;
  }

  IRS_FORCE_INLINE double LatitudeOfAuthalic(double authalic) const noexcept {
    return authalic + _authalic.At(Turn{authalic});
  }

 private:
  double _e2;
  double _e;
  double _polar;
  std::array<double, 24> _shift;
  LatitudeSeries _conformal;
  LatitudeSeries _to_authalic;
  LatitudeSeries _authalic;
};

class MeridianArc {
 public:
  explicit MeridianArc(double flattening) noexcept;

  IRS_FORCE_INLINE double To(double latitude) const noexcept {
    return To(latitude, Turn{latitude});
  }
  IRS_FORCE_INLINE double To(double latitude, const Turn& turn) const noexcept {
    return _radius * (latitude + _rectifying.At(turn));
  }

  IRS_FORCE_INLINE double Latitude(double arc) const noexcept {
    const auto rectifying = arc / _radius;
    return rectifying + _geographic.At(Turn{rectifying});
  }

  double Radius() const noexcept { return _radius; }

 private:
  double _radius;
  LatitudeSeries _rectifying;
  LatitudeSeries _geographic;
};

template<typename Step>
double Newton(double guess, double enough, Step&& step) noexcept {
  constexpr int kMostSteps = 100;
  for (int at = 0; at != kMostSteps; ++at) {
    const auto change = step(guess);
    guess -= change;
    if (!(std::abs(change) > enough)) {
      return guess;
    }
  }
  return kNoPlace;
}

template<typename Projection>
Point InvertByNewton(const Projection& projection, double x, double y,
                     Point guess) noexcept {
  constexpr int kMostSteps = 25;
  constexpr double kEnough = 1e-14;
  constexpr double kShift = 1e-6;
  constexpr double kMostChange = 0.3;
  constexpr double kSettled = 1e-9;
  double turn_by_x = 0;
  double turn_by_y = 0;
  double latitude_by_x = 0;
  double latitude_by_y = 0;
  auto turn = Limited(guess.x, std::numbers::pi);
  auto latitude = Limited(guess.y, kHalfPi);
  auto missed = std::numeric_limits<double>::infinity();
  for (int at = 0; at != kMostSteps; ++at) {
    const auto reached = projection.Forward(turn, latitude);
    const auto x_miss = reached.x - x;
    const auto y_miss = reached.y - y;
    const auto miss = std::max(std::abs(x_miss), std::abs(y_miss));
    if (!(miss > kEnough) || (miss < kSettled && miss >= missed)) {
      return miss <= kSettled ? Point{turn, latitude}
                              : Point{kNoPlace, kNoPlace};
    }
    missed = miss;
    if (at == 0 || miss > kSettled) {
      const auto turn_shift = turn > 0 ? -kShift : kShift;
      const auto latitude_shift = latitude > 0 ? -kShift : kShift;
      const auto beside = projection.Forward(turn + turn_shift, latitude);
      const auto above = projection.Forward(turn, latitude + latitude_shift);
      const auto x_by_turn = (beside.x - reached.x) / turn_shift;
      const auto y_by_turn = (beside.y - reached.y) / turn_shift;
      const auto x_by_latitude = (above.x - reached.x) / latitude_shift;
      const auto y_by_latitude = (above.y - reached.y) / latitude_shift;
      const auto det = x_by_turn * y_by_latitude - x_by_latitude * y_by_turn;
      if (det != 0) {
        turn_by_x = y_by_latitude / det;
        turn_by_y = -x_by_latitude / det;
        latitude_by_x = -y_by_turn / det;
        latitude_by_y = x_by_turn / det;
      }
    }
    turn = Limited(
      turn - Limited(x_miss * turn_by_x + y_miss * turn_by_y, kMostChange),
      std::numbers::pi);
    latitude = Limited(
      latitude -
        Limited(x_miss * latitude_by_x + y_miss * latitude_by_y, kMostChange),
      kHalfPi);
  }
  return {kNoPlace, kNoPlace};
}

}  // namespace irs::geo
