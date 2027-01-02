////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 1995-2003 Gerald Evenden
/// Copyright 2000-2026 Frank Warmerdam, Even Rouault and the authors of PROJ
///
/// Ported from PROJ, licensed under the MIT License, the text of which is in
/// resources/licenses/proj/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <numbers>
#include <span>

#include "iresearch/utils/geo/projection_spec.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"

namespace irs::geo {

inline constexpr double kPrecise = 1e-13;
inline constexpr double kEdge = 1e-9;

inline bool IsNearEquator(double sin) noexcept {
  constexpr double kNear = 0.5;
  return std::abs(sin) < kNear;
}

class Sinusoidal {
 public:
  explicit Sinusoidal(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening}, _arc{spec.flattening} {}

  Point Forward(double turn, double latitude) const noexcept {
    const Turn at{latitude};
    return {turn * _figure.ParallelRadius(at), _arc.To(latitude, at)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = _arc.Latitude(y);
    return {TurnAt(x, _figure.ParallelRadius(Turn{latitude})), latitude};
  }

 private:
  Figure _figure;
  MeridianArc _arc;
};

class EqualEarth {
 public:
  static constexpr double kRoot = std::numbers::sqrt3 / 2;

  static constexpr double Height(double angle) noexcept {
    const auto a2 = angle * angle;
    return angle * (1.340264 - 0.081106 * a2 +
                    a2 * a2 * a2 * (0.000893 + 0.003796 * a2));
  }

  static double Slope(double angle) noexcept {
    const auto a2 = angle * angle;
    return 1.340264 - 3 * 0.081106 * a2 +
           a2 * a2 * a2 * (7 * 0.000893 + 9 * 0.003796 * a2);
  }

  explicit EqualEarth(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _scale{std::sqrt(_figure.PolarAuthalic() / 2)} {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto sin =
      _figure.Authalic(std::sin(latitude)) / _figure.PolarAuthalic();
    const auto angle = Arcsine(kRoot * sin);
    return {_scale * turn * std::cos(angle) / (kRoot * Slope(angle)),
            _scale * Height(angle)};
  }

  Point Inverse(double x, double y) const noexcept {
    constexpr auto kMost = Height(std::numbers::pi / 3);
    constexpr double kBeyond = 1 + 1e-12;
    const auto goal = y / _scale;
    if (!(std::abs(goal) <= kMost * kBeyond)) {
      return {kNoPlace, kNoPlace};
    }
    const auto angle = Newton(goal, kPrecise, [&](double at) {
      return (Height(at) - goal) / Slope(at);
    });
    return {TurnAt(x, _scale * std::cos(angle) / (kRoot * Slope(angle))),
            _figure.LatitudeOfAuthalic(Arcsine(std::sin(angle) / kRoot))};
  }

 private:
  Figure _figure;
  double _scale;
};

class MollweideShape {
 public:
  constexpr MollweideShape(double x, double y, double p) noexcept
    : _x{x}, _y{y}, _p{p} {}

  static MollweideShape Between(double parallel) noexcept {
    const auto sin = std::sin(parallel);
    const auto p = 2 * parallel + std::sin(2 * parallel);
    const auto radius = std::sqrt(2 * std::numbers::pi * sin / p);
    return {2 * radius / std::numbers::pi, radius / sin, p};
  }

  static Turn Half(double p, double latitude) noexcept {
    constexpr double kEnough = 1e-13;
    const auto sin = std::sin(latitude);
    if (IsNearEquator(sin)) {
      const auto sum = p * sin;
      return Turn{Newton(sum / 2, kEnough,
                         [&](double at) {
                           const Turn turn{at};
                           return (at + turn.sin - sum) / (1 + turn.cos);
                         }) /
                  2};
    }
    const auto rest = std::numbers::pi - p + p * ShortOfPole(latitude);
    const auto root = std::cbrt(6 * rest);
    const auto short_of_pole =
      Newton(root * (1 + root * root / 60), kEnough, [&](double at) {
        return at == 0
                 ? 0
                 : (MinusSine(at) - rest) / (2 * Square(std::sin(at / 2)));
      });
    const Turn half{short_of_pole / 2};
    return {std::copysign(half.cos, latitude), half.sin};
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto at = Half(_p, latitude);
    return {_x * turn * at.cos, _y * at.sin};
  }

  double WidthAt(double y) const noexcept {
    return _x * std::cos(ArcsineWithin(y / _y));
  }

  Point Inverse(double x, double y) const noexcept {
    const auto angle = ArcsineWithin(y / _y);
    return {TurnAt(x, _x * std::cos(angle)),
            ArcsineWithin((2 * angle + std::sin(2 * angle)) / _p)};
  }

 private:
  double _x;
  double _y;
  double _p;
};

struct Mollweide : MollweideShape {
  explicit Mollweide(const ProjectionSpec&) noexcept
    : MollweideShape{MollweideShape::Between(kHalfPi)} {}
};

struct Wagner4 : MollweideShape {
  explicit Wagner4(const ProjectionSpec&) noexcept
    : MollweideShape{MollweideShape::Between(std::numbers::pi / 3)} {}
};

struct Wagner5 : MollweideShape {
  explicit Wagner5(const ProjectionSpec&) noexcept
    : MollweideShape{0.90977, 1.65014, 3.00896} {}
};

struct Wagner7 {
  static constexpr double kWide = 2.66723;
  static constexpr double kHigh = 1.24104;
  static constexpr double kPole = 0.90630778703664996;

  explicit Wagner7(const ProjectionSpec&) noexcept {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto sin = kPole * std::sin(latitude);
    const auto cos = std::sqrt(1 - sin * sin);
    const Turn across{turn / 3};
    const auto spread = 1 / std::sqrt((1 + cos * across.cos) / 2);
    return {kWide * cos * across.sin * spread, kHigh * sin * spread};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto east = x / kWide;
    const auto north = y / kHigh;
    const auto spread2 = 1 - (east * east + north * north) / 4;
    const auto spread = std::sqrt(spread2);
    const auto sin = spread * north / kPole;
    const auto cos = std::sqrt(std::max((1 - sin) * (1 + sin), 0.0));
    const auto turn = 3 * std::atan2(spread * east, 2 * spread2 - 1);
    return {TurnAt(turn * cos, cos), ArcsineWithin(sin)};
  }
};

struct Eckert1 {
  explicit Eckert1(const ProjectionSpec&) noexcept {}

  static constexpr double kScale = 0.92131773192356127802;

  Point Forward(double turn, double latitude) const noexcept {
    return {kScale * turn * (1 - std::abs(latitude) / std::numbers::pi),
            kScale * latitude};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = y / kScale;
    return {TurnAt(x, kScale * (1 - std::abs(latitude) / std::numbers::pi)),
            latitude};
  }
};

struct Eckert2 {
  explicit Eckert2(const ProjectionSpec&) noexcept {}

  static constexpr double kWide = 0.46065886596178063902;
  static constexpr double kHigh = 1.44720250911653531871;

  Point Forward(double turn, double latitude) const noexcept {
    const auto root = std::sqrt(4 - 3 * std::sin(std::abs(latitude)));
    return {kWide * turn * root, std::copysign(kHigh * (2 - root), latitude)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto root = 2 - std::abs(y) / kHigh;
    if (root < 1 - kEdge) {
      return {kNoPlace, kNoPlace};
    }
    return {TurnAt(x, kWide * root),
            std::copysign(Arcsine((4 - root * root) / 3), y)};
  }
};

struct Eckert3 {
  explicit Eckert3(const ProjectionSpec&) noexcept {}

  static constexpr double kWide = 0.42223820031577120149;
  static constexpr double kHigh = 0.84447640063154240298;

  static double Width(double latitude) noexcept {
    return kWide * (1 + std::sqrt(std::max(
                          1 - Square(latitude * 2 / std::numbers::pi), 0.0)));
  }

  Point Forward(double turn, double latitude) const noexcept {
    return {turn * Width(latitude), kHigh * latitude};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = y / kHigh;
    return {TurnAt(x, Width(latitude)), latitude};
  }
};

struct Eckert4 {
  explicit Eckert4(const ProjectionSpec&) noexcept {}

  static constexpr double kWide = 0.42223820031577120149;
  static constexpr double kHigh = 1.32650042817700232218;
  static constexpr double kSum = 2 + kHalfPi;

  static Turn AngleAt(double latitude) noexcept {
    const auto sin = std::sin(latitude);
    if (IsNearEquator(sin)) {
      const auto goal = kSum * sin;
      return Turn{Newton(goal / 4, kPrecise, [&](double at) {
        const Turn now{at};
        return (at + now.sin * (now.cos + 2) - goal) /
               (2 * now.cos * (1 + now.cos));
      })};
    }
    const auto rest = kSum * ShortOfPole(latitude);
    const auto root = std::sqrt(rest);
    const Turn short_of_pole{
      Newton(root * (1 - root / 3), kPrecise, [&](double at) {
        const auto now = std::sin(at);
        return at == 0 ? 0
                       : (MinusSine(2 * at) / 2 + 4 * Square(std::sin(at / 2)) -
                          rest) /
                           (2 * now * (1 + now));
      })};
    return {std::copysign(short_of_pole.cos, latitude), short_of_pole.sin};
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto at = AngleAt(latitude);
    return {kWide * turn * (1 + at.cos), kHigh * at.sin};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto angle = ArcsineWithin(y / kHigh);
    const Turn at{angle};
    return {TurnAt(x, kWide * (1 + at.cos)),
            ArcsineWithin((angle + at.sin * (at.cos + 2)) / kSum)};
  }
};

struct Eckert5 {
  explicit Eckert5(const ProjectionSpec&) noexcept {}

  static constexpr double kWide = 0.44101277172455148219;

  Point Forward(double turn, double latitude) const noexcept {
    return {kWide * (1 + std::cos(latitude)) * turn, 2 * kWide * latitude};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = y / (2 * kWide);
    return {TurnAt(x, kWide * (1 + std::cos(latitude))), latitude};
  }
};

struct Eckert6 {
  explicit Eckert6(const ProjectionSpec&) noexcept {}

  static constexpr double kSum = 1 + kHalfPi;
  static constexpr double kScale = 0.44101277172455148219;

  Point Forward(double turn, double latitude) const noexcept {
    const auto goal = kSum * std::sin(latitude);
    const auto angle = Newton(latitude, 1e-12, [&](double at) {
      const Turn now{at};
      return (at + now.sin - goal) / (1 + now.cos);
    });
    return {kScale * turn * (1 + std::cos(angle)), 2 * kScale * angle};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto angle = y / (2 * kScale);
    return {TurnAt(x, kScale * (1 + std::cos(angle))),
            ArcsineWithin((angle + std::sin(angle)) / kSum)};
  }
};

class Winkel1 {
 public:
  explicit Winkel1(const ProjectionSpec& spec) noexcept
    : _cos{std::cos(spec.true_scale.value_or(0) * kRadian)} {}

  Point Forward(double turn, double latitude) const noexcept {
    return {turn * (_cos + std::cos(latitude)) / 2, latitude};
  }

  Point Inverse(double x, double y) const noexcept {
    return {TurnAt(x, (_cos + std::cos(y)) / 2), y};
  }

 private:
  double _cos;
};

class Winkel2 {
 public:
  explicit Winkel2(const ProjectionSpec& spec) noexcept
    : _cos{std::cos(spec.first_parallel * kRadian)} {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto at = MollweideShape::Half(std::numbers::pi, latitude);
    return {turn * (at.cos + _cos) / 2,
            kQuarterPi * (at.sin + latitude * 2 / std::numbers::pi)};
  }

  Point Inverse(double x, double y) const noexcept {
    return InvertByNewton(*this, x, y, {x, y});
  }

 private:
  double _cos;
};

struct Aitoff {
  explicit Aitoff(const ProjectionSpec&) noexcept {}

  Point Forward(double turn, double latitude) const noexcept {
    const Turn half{turn / 2};
    const Turn at{latitude};
    const auto sin = std::hypot(at.cos * half.sin, at.sin);
    const auto spread = sin == 0 ? 1 : std::atan2(sin, at.cos * half.cos) / sin;
    return {2 * at.cos * half.sin * spread, at.sin * spread};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto half = x / 2;
    const auto angle = std::hypot(half, y);
    constexpr double kMost = kHalfPi + 1e-7;
    if (!(angle <= kMost)) {
      return {kNoPlace, kNoPlace};
    }
    const Turn at{angle};
    const auto sin = angle == 0 ? 0 : y / angle * at.sin;
    const auto cos = std::sqrt((1 - sin) * (1 + sin));
    const auto turn = 2 * std::atan2(half * at.sin, angle * at.cos);
    return {TurnAt(turn * cos, cos), Arcsine(sin)};
  }
};

class WinkelTripel {
 public:
  explicit WinkelTripel(const ProjectionSpec& spec) noexcept
    : _aitoff{spec}, _cos{std::cos(spec.first_parallel * kRadian)} {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto [x, y] = _aitoff.Forward(turn, latitude);
    return {(x + turn * _cos) / 2, (y + latitude) / 2};
  }

  Point Inverse(double x, double y) const noexcept {
    return InvertByNewton(*this, x, y, {x, y});
  }

 private:
  Aitoff _aitoff;
  double _cos;
};

struct Hammer {
  explicit Hammer(const ProjectionSpec&) noexcept {}

  Point Forward(double turn, double latitude) const noexcept {
    const Turn half{turn / 2};
    const Turn at{latitude};
    const auto spread = std::sqrt(2 / (1 + at.cos * half.cos));
    return {2 * spread * at.cos * half.sin, spread * at.sin};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto spread2 = 1 - x * x / 16 - y * y / 4;
    const auto spread = std::sqrt(spread2);
    const auto sin = spread * y;
    const auto cos = std::sqrt(std::max((1 - sin) * (1 + sin), 0.0));
    const auto turn = 2 * std::atan2(x / 2 * spread, 2 * spread2 - 1);
    return {TurnAt(turn * cos, cos), ArcsineWithin(sin)};
  }
};

struct Robinson {
  explicit Robinson(const ProjectionSpec&) noexcept {}

  static constexpr double kWide = 0.8487;
  static constexpr double kHigh = 1.3523;
  static constexpr size_t kNodes = 18;

  struct Cubic {
    double At(double t) const noexcept {
      return c0 + t * (c1 + t * (c2 + t * c3));
    }
    double Slope(double t) const noexcept {
      return c1 + t * (2 * c2 + t * 3 * c3);
    }

    float c0;
    float c1;
    float c2;
    float c3;
  };

  static constexpr std::array<Cubic, kNodes + 1> kLengths = {{
    {1.0f, 2.2199e-17f, -7.15515e-05f, 3.1103e-06f},
    {0.9986f, -0.000482243f, -2.4897e-05f, -1.3309e-06f},
    {0.9954f, -0.00083103f, -4.48605e-05f, -9.86701e-07f},
    {0.99f, -0.00135364f, -5.9661e-05f, 3.6777e-06f},
    {0.9822f, -0.00167442f, -4.49547e-06f, -5.72411e-06f},
    {0.973f, -0.00214868f, -9.03571e-05f, 1.8736e-08f},
    {0.96f, -0.00305085f, -9.00761e-05f, 1.64917e-06f},
    {0.9427f, -0.00382792f, -6.53386e-05f, -2.6154e-06f},
    {0.9216f, -0.00467746f, -0.00010457f, 4.81243e-06f},
    {0.8962f, -0.00536223f, -3.23831e-05f, -5.43432e-06f},
    {0.8679f, -0.00609363f, -0.000113898f, 3.32484e-06f},
    {0.835f, -0.00698325f, -6.40253e-05f, 9.34959e-07f},
    {0.7986f, -0.00755338f, -5.00009e-05f, 9.35324e-07f},
    {0.7597f, -0.00798324f, -3.5971e-05f, -2.27626e-06f},
    {0.7186f, -0.00851367f, -7.01149e-05f, -8.6303e-06f},
    {0.6732f, -0.00986209f, -0.000199569f, 1.91974e-05f},
    {0.6213f, -0.010418f, 8.83923e-05f, 6.24051e-06f},
    {0.5722f, -0.00906601f, 0.000182f, 6.24051e-06f},
    {0.5322f, -0.00677797f, 0.000275608f, 6.24051e-06f},
  }};

  static constexpr std::array<Cubic, kNodes + 1> kHeights = {{
    {-5.20417e-18f, 0.0124f, 1.21431e-18f, -8.45284e-11f},
    {0.062f, 0.0124f, -1.26793e-09f, 4.22642e-10f},
    {0.124f, 0.0124f, 5.07171e-09f, -1.60604e-09f},
    {0.186f, 0.0123999f, -1.90189e-08f, 6.00152e-09f},
    {0.248f, 0.0124002f, 7.10039e-08f, -2.24e-08f},
    {0.31f, 0.0123992f, -2.64997e-07f, 8.35986e-08f},
    {0.372f, 0.0124029f, 9.88983e-07f, -3.11994e-07f},
    {0.434f, 0.0123893f, -3.69093e-06f, -4.35621e-07f},
    {0.4958f, 0.0123198f, -1.02252e-05f, -3.45523e-07f},
    {0.5571f, 0.0121916f, -1.54081e-05f, -5.82288e-07f},
    {0.6176f, 0.0119938f, -2.41424e-05f, -5.25327e-07f},
    {0.6769f, 0.011713f, -3.20223e-05f, -5.16405e-07f},
    {0.7346f, 0.0113541f, -3.97684e-05f, -6.09052e-07f},
    {0.7903f, 0.0109107f, -4.89042e-05f, -1.04739e-06f},
    {0.8435f, 0.0103431f, -6.4615e-05f, -1.40374e-09f},
    {0.8936f, 0.00969686f, -6.4636e-05f, -8.547e-06f},
    {0.9394f, 0.00840947f, -0.000192841f, -4.2106e-06f},
    {0.9761f, 0.00616527f, -0.000256f, -4.2106e-06f},
    {1.0f, 0.00328947f, -0.000319159f, -4.2106e-06f},
  }};

  Point Forward(double turn, double latitude) const noexcept {
    const auto degrees = std::abs(latitude) / kRadian;
    const auto node =
      std::min(static_cast<size_t>(degrees / 5 + 1e-14), kNodes);
    const auto rest = degrees - 5 * static_cast<double>(node);
    return {kLengths[node].At(rest) * kWide * turn,
            std::copysign(kHeights[node].At(rest) * kHigh, latitude)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto up = std::abs(y) / kHigh;
    constexpr double kBeyond = 1.000001;
    if (!(up <= kBeyond)) {
      return {kNoPlace, kNoPlace};
    }
    if (up >= 1) {
      return {TurnAt(x, kWide * kLengths[kNodes].c0),
              std::copysign(kHalfPi, y)};
    }
    auto node = static_cast<size_t>(up * kNodes);
    while (kHeights[node].c0 > up) {
      --node;
    }
    constexpr double kAtNode = 1e-12;
    while (kHeights[node + 1].c0 <= up + kAtNode) {
      ++node;
    }
    const auto& cubic = kHeights[node];
    const auto rest =
      Newton(5 * (up - cubic.c0) / (kHeights[node + 1].c0 - cubic.c0), 1e-10,
             [&](double t) { return (cubic.At(t) - up) / cubic.Slope(t); });
    return {TurnAt(x, kWide * kLengths[node].At(rest)),
            std::copysign((5 * static_cast<double>(node) + rest) * kRadian, y)};
  }
};

struct NaturalEarth {
  explicit NaturalEarth(const ProjectionSpec&) noexcept {}

  static double Width(double l2) noexcept {
    return 0.8707 +
           l2 * (-0.131979 +
                 l2 * (-0.013791 + l2 * l2 * l2 * (0.003971 - 0.001529 * l2)));
  }

  static double Height(double latitude, double l2) noexcept {
    const auto l4 = l2 * l2;
    return latitude *
           (1.007226 +
            l2 * (0.015085 + l4 * (-0.044475 + 0.028874 * l2 - 0.005916 * l4)));
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto l2 = latitude * latitude;
    return {turn * Width(l2), Height(latitude, l2)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = Newton(y, 1e-11, [&](double at) {
      const auto l2 = at * at;
      const auto l4 = l2 * l2;
      return (Height(at, l2) - y) /
             (1.007226 +
              l2 * (3 * 0.015085 + l4 * (7 * -0.044475 + 9 * 0.028874 * l2 -
                                         11 * 0.005916 * l4)));
    });
    return {TurnAt(x, Width(latitude * latitude)), latitude};
  }
};

struct NaturalEarth2 {
  explicit NaturalEarth2(const ProjectionSpec&) noexcept {}

  static double Width(double l2) noexcept {
    const auto l4 = l2 * l2;
    const auto l6 = l2 * l4;
    return 0.84719 - 0.13063 * l2 +
           l6 * l6 * (-0.04515 + 0.05494 * l2 - 0.02326 * l4 + 0.00331 * l6);
  }

  static double Height(double latitude, double l2) noexcept {
    const auto l4 = l2 * l2;
    return latitude *
           (1.01183 + l4 * l4 * (-0.02625 + 0.01926 * l2 - 0.00396 * l4));
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto l2 = latitude * latitude;
    return {turn * Width(l2), Height(latitude, l2)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = Newton(y, 1e-11, [&](double at) {
      const auto l2 = at * at;
      const auto l4 = l2 * l2;
      return (Height(at, l2) - y) /
             (1.01183 +
              l4 * l4 * (9 * -0.02625 + 11 * 0.01926 * l2 - 13 * 0.00396 * l4));
    });
    return {TurnAt(x, Width(latitude * latitude)), latitude};
  }
};

struct Times {
  explicit Times(const ProjectionSpec&) noexcept {}

  static constexpr double kHigh = 1.70711;

  static double Width(double tan) noexcept {
    return 0.74482 - 0.34588 * Square(std::sin(kQuarterPi * tan));
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto tan = std::tan(latitude / 2);
    return {turn * Width(tan), kHigh * tan};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto tan = y / kHigh;
    return {TurnAt(x, Width(tan)), 2 * std::atan(tan)};
  }
};

struct VanDerGrinten {
  explicit VanDerGrinten(const ProjectionSpec&) noexcept {}

  static constexpr double kTiny = 1e-10;

  Point Forward(double turn, double latitude) const noexcept {
    const auto sin = std::min(std::abs(latitude / kHalfPi), 1.0);
    if (std::abs(latitude) <= kTiny) {
      return {turn, 0};
    }
    if (std::abs(turn) <= kTiny || 1 - sin < kTiny) {
      return {0, std::copysign(std::numbers::pi * std::tan(std::asin(sin) / 2),
                               latitude)};
    }
    const auto cos = std::sqrt((1 - sin) * (1 + sin));
    const auto a =
      std::abs(std::numbers::pi / turn - turn / std::numbers::pi) / 2;
    const auto a2 = a * a;
    const auto g = cos * (1 + cos) / (sin * (1 + cos - sin));
    const auto p = g * (2 / sin - 1);
    const auto p2 = p * p;
    const auto more = 4 * g * g * (1 - sin) / (sin * sin);
    const auto between = a * (p2 - g);
    const auto x =
      more / (between + std::sqrt(between * between + (p2 + a2) * more));
    const auto y =
      (a2 * (2 * g - 1) + g * g) /
      (p * (a2 + g) + a * std::sqrt((a2 + 1) * more + a2 * Square(g - 1)));
    return {std::copysign(std::numbers::pi * x, turn),
            std::copysign(std::numbers::pi * y, latitude)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto x2 = x * x;
    const auto up = std::abs(y);
    if (up < kTiny) {
      const auto t = x2 * x2 + 2 * std::numbers::pi * std::numbers::pi *
                                 (x2 + std::numbers::pi * std::numbers::pi / 2);
      return {
        std::abs(x) <= kTiny
          ? 0
          : (x2 - std::numbers::pi * std::numbers::pi + std::sqrt(t)) / (2 * x),
        0};
    }
    const auto y2 = y * y;
    const auto r = x2 + y2;
    constexpr double kMost = std::numbers::pi * std::numbers::pi;
    constexpr double kBeyond = 1e-6;
    if (!(r <= kMost + kBeyond)) {
      return {kNoPlace, kNoPlace};
    }
    const auto r2 = r * r;
    const auto c1 =
      -std::numbers::pi * up * (r + std::numbers::pi * std::numbers::pi);
    const auto c3 =
      r2 +
      2 * std::numbers::pi *
        (up * r + std::numbers::pi * (y2 + std::numbers::pi * (up + kHalfPi)));
    const auto c2 =
      (c1 + std::numbers::pi * std::numbers::pi * (r - 3 * y2)) / c3;
    const auto c0 = std::numbers::pi * up;
    const auto a = c1 / c3 - c2 * c2 / 3;
    const auto m = 2 * std::sqrt(-a / 3);
    const auto d =
      3 * (2.0 / 27 * c2 * c2 * c2 + (c0 * c0 - c2 * c1 / 3) / c3) / (a * m);
    if (!(std::abs(d) - kTiny <= 1)) {
      return {kNoPlace, kNoPlace};
    }
    auto angle = Arccosine(d);
    if (r > std::numbers::pi * std::numbers::pi) {
      angle = 2 * std::numbers::pi - angle;
    }
    const auto latitude =
      std::numbers::pi *
      (m * std::cos(angle / 3 + 4 * std::numbers::pi / 3) - c2 / 3);
    const auto t = r2 + 2 * kMost * (x2 - y2 + kMost / 2);
    const auto turn = std::abs(x) <= kTiny
                        ? 0
                        : (r - kMost + std::sqrt(std::max(t, 0.0))) / (2 * x);
    const auto width = std::sqrt(std::max(kMost - y2, 0.0)) / std::numbers::pi;
    return {TurnAt(turn * width, width), std::copysign(latitude, y)};
  }
};

class Loximuthal {
 public:
  explicit Loximuthal(const ProjectionSpec& spec) noexcept
    : _latitude{spec.first_parallel * kRadian},
      _cos{std::cos(_latitude)},
      _tan{std::tan(kQuarterPi + _latitude / 2)} {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto y = latitude - _latitude;
    return {turn * Width(latitude, y), y};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = y + _latitude;
    return {TurnAt(x, Width(latitude, y)), latitude};
  }

 private:
  double Width(double latitude, double y) const noexcept {
    constexpr double kClose = 1e-8;
    if (std::abs(y) < kClose) {
      return _cos;
    }
    if (std::abs(std::abs(latitude) - kHalfPi) < kClose) {
      return 0;
    }
    return y / std::log(std::tan(kQuarterPi + latitude / 2) / _tan);
  }

  double _latitude;
  double _cos;
  double _tan;
};

struct CrasterParabolic {
  explicit CrasterParabolic(const ProjectionSpec&) noexcept {}

  static constexpr double kWide = 0.97720502380583984317;
  static constexpr double kHigh = 3.06998012383946546542;

  Point Forward(double turn, double latitude) const noexcept {
    return {kWide * turn * (2 * std::cos(2 * latitude / 3) - 1),
            kHigh * std::sin(latitude / 3)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto latitude = 3 * std::asin(y / kHigh);
    return {TurnAt(x, kWide * (2 * std::cos(2 * latitude / 3) - 1)), latitude};
  }
};

struct QuarticAuthalic {
  explicit QuarticAuthalic(const ProjectionSpec&) noexcept {}

  Point Forward(double turn, double latitude) const noexcept {
    return {turn * std::cos(latitude) / std::cos(latitude / 2),
            2 * std::sin(latitude / 2)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto half = std::asin(y / 2);
    return {TurnAt(x, std::cos(2 * half) / std::cos(half)), 2 * half};
  }
};

struct FlatPolarQuartic {
  explicit FlatPolarQuartic(const ProjectionSpec&) noexcept {}

  static constexpr double kSum = 1 + std::numbers::sqrt2 / 2;
  static constexpr double kWide = 0.31245971410378249250;
  static constexpr double kHigh = 1.87475828462269495505;

  Point Forward(double turn, double latitude) const noexcept {
    const auto goal = kSum * std::sin(latitude);
    const auto angle = Newton(latitude, 1e-12, [&](double at) {
      return (std::sin(at / 2) + std::sin(at) - goal) /
             (std::cos(at / 2) / 2 + std::cos(at));
    });
    return {kWide * turn * (1 + 2 * std::cos(angle) / std::cos(angle / 2)),
            kHigh * std::sin(angle / 2)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto sin = y / kHigh;
    if (sin * sin > 0.5 + kEdge) {
      return {kNoPlace, kNoPlace};
    }
    const auto angle = 2 * std::asin(sin);
    return {TurnAt(x, kWide * (1 + 2 * std::cos(angle) / std::cos(angle / 2))),
            Arcsine((std::sin(angle / 2) + std::sin(angle)) / kSum)};
  }
};

class GoodeLobes {
 public:
  static constexpr bool kIsEndless = true;

  struct Shared {
    double by = 0;
    double from = 0;
  };

  struct Lobe {
    double east;
    double centre;
    Shared to_west{};
    Shared to_east{};
    bool has_east = true;
  };

  GoodeLobes(std::span<const Lobe> north, std::span<const Lobe> south) noexcept
    : _mollweide{MollweideShape::Between(kHalfPi)},
      _north{north},
      _south{south},
      _lift{kSeam - _mollweide.Forward(0, kSeam).y} {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto lobes = LobesAt(latitude);
    const auto& lobe = lobes[LobeAt(lobes, turn)];
    const auto apart = turn - lobe.centre;
    if (std::abs(latitude) < kSeam) {
      return {lobe.centre + apart * std::cos(latitude), latitude};
    }
    const auto [x, y] = _mollweide.Forward(apart, latitude);
    return {lobe.centre + x, y + LiftAt(latitude)};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto lobes = LobesAt(y);
    const auto at = LobeAt(lobes, x);
    const auto& lobe = lobes[at];
    auto width = std::cos(y);
    auto latitude = y;
    if (std::abs(y) >= kSeam) {
      const auto up = y - LiftAt(y);
      width = _mollweide.WidthAt(up);
      latitude = _mollweide.Inverse(0, up).y;
    }
    const auto beyond = [&](const Shared& shared) {
      return std::abs(latitude) >= shared.from - kEdge ? shared.by : 0;
    };
    const auto west = at == 0 ? -std::numbers::pi : lobes[at - 1].east;
    return {
      lobe.centre + TurnBetween(x - lobe.centre, width,
                                west - beyond(lobe.to_west) - lobe.centre,
                                lobe.east + beyond(lobe.to_east) - lobe.centre),
      latitude};
  }

 private:
  static constexpr double kSeam = (40 + 44.0 / 60 + 11.8 / 3600) * kRadian;

  double LiftAt(double y) const noexcept { return y < 0 ? -_lift : _lift; }

  std::span<const Lobe> LobesAt(double y) const noexcept {
    return y >= 0 ? _north : _south;
  }

  static size_t LobeAt(std::span<const Lobe> lobes, double x) noexcept {
    size_t at = 0;
    while (at + 1 != lobes.size() &&
           (lobes[at].has_east ? x > lobes[at].east : x >= lobes[at].east)) {
      ++at;
    }
    return at;
  }

  MollweideShape _mollweide;
  std::span<const Lobe> _north;
  std::span<const Lobe> _south;
  double _lift;
};

struct Goode : GoodeLobes {
  static constexpr Shared kGreenland{30 * kRadian, 60 * kRadian};
  static constexpr Shared kEastGreenland{10 * kRadian, 60 * kRadian};
  static constexpr Shared kSiberia{20 * kRadian, 50 * kRadian};
  static constexpr Lobe kNorth[] = {
    {-40 * kRadian, -100 * kRadian, {}, kGreenland},
    {180 * kRadian, 30 * kRadian, kEastGreenland, kSiberia}};
  static constexpr Lobe kSouth[] = {{-100 * kRadian, -160 * kRadian},
                                    {-20 * kRadian, -60 * kRadian},
                                    {80 * kRadian, 20 * kRadian},
                                    {180 * kRadian, 140 * kRadian}};

  explicit Goode(const ProjectionSpec&) noexcept : GoodeLobes{kNorth, kSouth} {}
};

struct GoodeOcean : GoodeLobes {
  static constexpr Shared kBering{20 * kRadian, 50 * kRadian};
  static constexpr Shared kKerguelen{10 * kRadian, 40 * kRadian};
  static constexpr Lobe kNorth[] = {
    {-90 * kRadian, -140 * kRadian, kBering},
    {60 * kRadian, -10 * kRadian, {}, {}, /*has_east=*/false},
    {180 * kRadian, 130 * kRadian, {}, kBering}};
  static constexpr Lobe kSouth[] = {
    {-60 * kRadian, -110 * kRadian},
    {90 * kRadian, 20 * kRadian, {}, kKerguelen, /*has_east=*/false},
    {180 * kRadian, 150 * kRadian}};

  explicit GoodeOcean(const ProjectionSpec&) noexcept
    : GoodeLobes{kNorth, kSouth} {}
};

class EllipticSquare {
 public:
  static constexpr double kHalfSide = 1.8540746773013719;

  struct Found {
    double sum;
    double difference;
    double rest;
  };

  static double Integral(double angle) noexcept {
    constexpr double kFirst = 2.19174570831038;
    constexpr double kTerms[] = {
      -8.58691003636495e-07, 2.02692115653689e-07, 3.12960480765314e-05,
      5.30394739921063e-05,  -0.0012804644680613,  -0.00575574836830288,
      0.0914203033408211,
    };
    const auto part = angle * 2 / std::numbers::pi;
    const auto y = 2 * part * part - 1;
    double sum = 0;
    double before = 0;
    for (const auto term : kTerms) {
      const auto next = 2 * y * sum - before + term;
      before = sum;
      sum = next;
    }
    return angle * (y * sum - before + kFirst / 2);
  }

  static Point Of(double a, double b, double left) noexcept {
    const auto product = a * b;
    const auto root = std::sqrt(left + product * product);
    const auto m = std::atan2(
      (a + b) / std::sqrt(1 + root + product),
      std::sqrt(product > 0 ? left / (root + product) : root - product));
    const auto n = std::atan2(
      (b - a) / std::sqrt(1 + root - product),
      std::sqrt(product < 0 ? left / (root - product) : root + product));
    return {Integral(m), Integral(n)};
  }

  static Found Back(double x, double y) noexcept {
    const auto turn_of = [](double integral) {
      constexpr double kBeyond = 1e-9;
      const auto guess = integral * (kHalfPi / kHalfSide);
      const auto angle = Newton(guess, kPrecise, [&](double at) {
        return (Integral(at) - integral) *
               std::sqrt(1 - Square(std::sin(at)) / 2);
      });
      return std::abs(integral) <= kHalfSide + kBeyond
               ? Turn{Limited(angle, kHalfPi)}
               : Turn{kNoPlace, kNoPlace};
    };
    const auto across = turn_of(x);
    const auto up = turn_of(y);
    return {.sum = across.sin * std::sqrt(2 - up.sin * up.sin),
            .difference = up.sin * std::sqrt(2 - across.sin * across.sin),
            .rest = across.cos * up.cos};
  }

  static Point Turned(const Point& place) noexcept {
    return {(place.x - place.y) / std::numbers::sqrt2,
            (place.x + place.y) / std::numbers::sqrt2};
  }
};

struct AdamsSquare {
  explicit AdamsSquare(const ProjectionSpec&) noexcept {}

  Point Forward(double turn, double latitude) const noexcept {
    const auto sin = std::tan(latitude / 2);
    const auto cos2 = std::max(1 - sin * sin, 0.0);
    const auto along = std::cos(turn / 2);
    return EllipticSquare::Turned(EllipticSquare::Of(
      std::sqrt(cos2) * std::sin(turn / 2), sin, cos2 * along * along));
  }

  Point Inverse(double x, double y) const noexcept {
    const auto [sum, difference, rest] = EllipticSquare::Back(
      (x + y) / std::numbers::sqrt2, (y - x) / std::numbers::sqrt2);
    return {2 * std::atan2((sum - difference) / 2, rest),
            2 * std::atan((sum + difference) / 2)};
  }
};

class Spilhaus {
 public:
  explicit Spilhaus(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _square{spec},
      _rotation{spec.rectified.value_or(0) * kRadian} {
    const Turn latitude{spec.latitude * kRadian};
    const Turn azimuth{spec.azimuth.value_or(0) * kRadian};
    const auto tan = _figure.ConformalTangent(latitude);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    const auto sin = -cos * azimuth.cos;
    _pole = {sin, std::sqrt(1 - sin * sin)};
    const bool is_plain = tan == 0 && azimuth.sin == 0;
    _start = is_plain ? std::numbers::pi
                      : std::atan2(azimuth.sin / azimuth.cos, -tan * cos);
    _turned = is_plain ? 0 : std::numbers::pi + std::atan2(-azimuth.sin, -tan);
    _scale = spec.scale * _figure.ParallelRadius(latitude) / cos;
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto tan = _figure.ConformalTangent(Turn{latitude});
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    const auto sin = tan * cos;
    const Turn across{turn - _start};
    const auto up = Arcsine(_pole.sin * sin - _pole.cos * cos * across.cos);
    const auto along = std::remainder(
      _turned + std::atan2(cos * across.sin,
                           _pole.sin * cos * across.cos + _pole.cos * sin),
      2 * std::numbers::pi);
    const auto [x, y] = _square.Forward(along, up);
    return {-(x * _rotation.cos + y * _rotation.sin) * _scale,
            -(y * _rotation.cos - x * _rotation.sin) * _scale};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto [along, up] =
      _square.Inverse(-(x * _rotation.cos - y * _rotation.sin) / _scale,
                      -(x * _rotation.sin + y * _rotation.cos) / _scale);
    const Turn at{up};
    const Turn across{along - _turned};
    const auto sin = _pole.sin * at.sin + _pole.cos * at.cos * across.cos;
    const auto turn =
      _start + std::atan2(at.cos * across.sin,
                          _pole.sin * at.cos * across.cos - _pole.cos * at.sin);
    return {std::remainder(turn, 2 * std::numbers::pi),
            _figure.LatitudeOfConformal(std::tan(Arcsine(sin)))};
  }

 private:
  Figure _figure;
  AdamsSquare _square;
  Turn _rotation;
  Turn _pole{0, 1};
  double _start;
  double _turned;
  double _scale;
};

class PeirceQuincuncial {
 public:
  explicit PeirceQuincuncial(const ProjectionSpec& spec,
                             bool is_square) noexcept
    : _scale{spec.scale}, _is_square{is_square} {}

  Point Forward(double turn, double latitude) const noexcept {
    const Turn across{turn};
    const auto cos = std::cos(latitude) / std::numbers::sqrt2;
    const auto sin = std::sin(latitude);
    const auto north =
      EllipticSquare::Of(cos * (across.sin + across.cos),
                         cos * (across.sin - across.cos), sin * sin);
    const auto quarter = turn / std::numbers::pi;
    const auto [x, y] = latitude >= 0     ? north
                        : quarter < -0.75 ? Folded(north, 0, 1)
                        : quarter < -0.25 ? Folded(north, -1, 0)
                        : quarter < 0.25  ? Folded(north, 0, -1)
                        : quarter < 0.75  ? Folded(north, 1, 0)
                                          : Folded(north, 0, 1);
    const Point place{_scale * x, _scale * y};
    return _is_square ? EllipticSquare::Turned(place) : place;
  }

  Point Inverse(double x, double y) const noexcept {
    const auto diamond = _is_square ? Point{(x + y) / std::numbers::sqrt2,
                                            (y - x) / std::numbers::sqrt2}
                                    : Point{x, y};
    const Point place{diamond.x / _scale, diamond.y / _scale};
    const auto side = [](double at) {
      return std::abs(at) > EllipticSquare::kHalfSide ? std::copysign(1, at)
                                                      : 0;
    };
    const auto across = side(place.x);
    const auto up = side(place.y);
    const auto north =
      across != 0 || up != 0 ? Folded(place, across, up) : place;
    constexpr double kBeyond = 1e-7;
    const bool is_empty =
      (across != 0 && up != 0) ||
      (across != 0 && std::abs(north.y) > across * north.x + kBeyond) ||
      (up != 0 && std::abs(north.x) > up * north.y + kBeyond);
    if (is_empty) {
      return {kNoPlace, kNoPlace};
    }
    const auto [sum, difference, rest] = EllipticSquare::Back(north.x, north.y);
    const auto latitude =
      std::atan2(rest, std::hypot(sum, difference) / std::numbers::sqrt2);
    return {std::atan2(sum, -difference),
            across != 0 || up != 0 ? -latitude : latitude};
  }

 private:
  static Point Folded(const Point& place, double across, double up) noexcept {
    constexpr double kSide = 2 * EllipticSquare::kHalfSide;
    return {across == 0 ? place.x : across * kSide - place.x,
            up == 0 ? place.y : up * kSide - place.y};
  }

  double _scale;
  bool _is_square;
};

struct PeirceSquare : PeirceQuincuncial {
  explicit PeirceSquare(const ProjectionSpec& spec) noexcept
    : PeirceQuincuncial{spec, true} {}
};

struct PeirceDiamond : PeirceQuincuncial {
  explicit PeirceDiamond(const ProjectionSpec& spec) noexcept
    : PeirceQuincuncial{spec, false} {}
};

}  // namespace irs::geo
