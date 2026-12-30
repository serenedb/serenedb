////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2008-2026 Charles Karney
///
/// Ported from GeographicLib, licensed under the MIT License, the text of which
/// is in resources/licenses/geographiclib/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/spheroid.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <limits>
#include <numbers>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/longitudes.hpp"

namespace irs::geo {
namespace {

using std::numbers::pi;

constexpr double kEpsilon = std::numeric_limits<double>::epsilon();
constexpr double kTiny = 0x1p-511;
constexpr double kRootEpsilon = 0x1p-26;
constexpr double kStrip = 200 * kEpsilon;
constexpr double kCut = 1000 * kRootEpsilon;
constexpr int kNewtonSteps = 20;
constexpr int kSteps = kNewtonSteps + std::numeric_limits<double>::digits + 10;

constexpr double kA1[] = {1, 4, 64, 0, 256};
constexpr double kC1[] = {-1,  6,   -16, 32, -9,  64, -128, 2048, 9,
                          -16, 768, 3,   -5, 512, -7, 1280, -7,   2048};
constexpr double kC1p[] = {205,  -432,  768,  1536, 4005,  -4736,
                           3840, 12288, -225, 116,  384,   -7173,
                           2695, 7680,  3467, 7680, 38081, 61440};
constexpr double kA2[] = {-11, -28, -192, 0, 256};
constexpr double kC2[] = {1,  2,   16, 32, 35,  64, 384,  2048, 15,
                          80, 768, 7,  35, 512, 63, 1280, 77,   2048};
constexpr double kA3[] = {-3, 128, -2, -3, 64, -1, -3, -1, 16,
                          3,  -1,  -2, 8,  1,  -1, 2,  1,  1};
constexpr double kC3[] = {
  3,   128, 2,   5,   128, -1,  3,  3,   64, -1,  0,   1,  8,   -1, 1,
  4,   5,   256, 1,   3,   128, -3, -2,  3,  64,  1,   -3, 2,   32, 7,
  512, -10, 9,   384, 5,   -9,  5,  192, 7,  512, -14, 7,  512, 21, 2560,
};
constexpr double kC4[] = {
  97,     15015,  1088,  156,   45045,  -224,   -4784,  1573,   45045, -10656,
  14144,  -4576,  -858,  45045, 64,     624,    -4576,  6864,   -3003, 15015,
  100,    208,    572,   3432,  -12012, 30030,  45045,  1,      9009,  -2944,
  468,    135135, 5792,  1040,  -1287,  135135, 5952,   -11648, 9152,  -2574,
  135135, -64,    -624,  4576,  -6864,  3003,   135135, 8,      10725, 1856,
  -936,   225225, -8448, 4992,  -1144,  225225, -1440,  4160,   -4576, 1716,
  225225, -136,   63063, 1024,  -208,   105105, 3584,   -3328,  1144,  315315,
  -128,   135135, -2560, 832,   405405, 128,    99099,
};

constexpr double Square(double x) noexcept { return x * x; }

double Polynomial(const double* coefficients, int order, double x) noexcept {
  auto y = *coefficients++;
  while (order-- > 0) {
    y = y * x + *coefficients++;
  }
  return y;
}

class Table {
 public:
  explicit Table(const double* next) noexcept : _next{next} {}

  double Next(int order, double x, double factor = 1) noexcept {
    const auto value = factor * Polynomial(_next, order, x);
    _next += order + 1;
    return value / *_next++;
  }

 private:
  const double* _next;
};

void Fourier(const double* table, double expansion,
             Spheroid::Series& series) noexcept {
  Table rows{table};
  const auto squared = Square(expansion);
  auto power = expansion;
  for (int l = 1; l <= Spheroid::kOrder; ++l) {
    series[l] = rows.Next((Spheroid::kOrder - l) / 2, squared, power);
    power *= expansion;
  }
}

template<bool Sine, int Terms>
double SeriesAt(const Direction& angle,
                const Spheroid::Series& series) noexcept {
  const auto [sin, cos] = angle;
  const auto twice = 2 * (cos - sin) * (cos + sin);
  auto at = Terms + (Sine ? 1 : 0);
  auto y0 = Terms % 2 != 0 ? series[--at] : 0.0;
  auto y1 = 0.0;
  for (int pair = 0; pair != Terms / 2; ++pair) {
    y1 = twice * y0 - y1 + series[--at];
    y0 = twice * y1 - y0 + series[--at];
  }
  return Sine ? 2 * sin * cos * y0 : cos * (y0 - y1);
}

template<bool Sine, int Terms>
double SeriesBetween(const Direction& from, const Direction& to,
                     const Spheroid::Series& series) noexcept {
  return SeriesAt<Sine, Terms>(to, series) -
         SeriesAt<Sine, Terms>(from, series);
}

double LengthScale(double expansion) noexcept {
  const auto value = Table{kA1}.Next(3, Square(expansion));
  return 1 + (value + expansion) / (1 - expansion);
}

double ReducedScale(double expansion) noexcept {
  const auto value = Table{kA2}.Next(3, Square(expansion));
  return 1 + (value - expansion) / (1 + expansion);
}

double ExpansionOf(double squared) noexcept {
  return squared / (2 * (1 + std::sqrt(1 + squared)) + squared);
}

Direction Unit(const Direction& direction) noexcept {
  const auto length = std::sqrt(Square(direction.sin) + Square(direction.cos));
  return {direction.sin / length, direction.cos / length};
}

Direction OfRadians(double radians) noexcept {
  return {std::sin(radians), std::cos(radians)};
}

Direction Sum(const Direction& left, const Direction& right) noexcept {
  return {left.sin * right.cos + left.cos * right.sin,
          left.cos * right.cos - left.sin * right.sin};
}

double ArcBetween(const Direction& from, const Direction& to) noexcept {
  return std::atan2(std::max(0.0, from.cos * to.sin - from.sin * to.cos) + 0.0,
                    from.cos * to.cos + from.sin * to.sin);
}

double SurfaceLength(double expansion, double arc, const Direction& from,
                     const Direction& to) noexcept {
  Spheroid::Series series;
  Fourier(kC1, expansion, series);
  return LengthScale(expansion) *
         (arc + SeriesBetween<true, Spheroid::kOrder>(from, to, series));
}

struct ExactSum {
  double value;
  double error;
};

ExactSum AddExactly(double left, double right) noexcept {
  const auto sum = left + right;
  const auto left_part = sum - right;
  const auto right_part = sum - left_part;
  return {sum,
          sum != 0 ? 0 - ((left_part - left) + (right_part - right)) : sum};
}

double Wrapped(double degrees) noexcept {
  return std::abs(degrees) <= kEastmost ? degrees
                                        : std::remainder(degrees, kFullCircle);
}

ExactSum TurnBetween(double from, double to) noexcept {
  const auto rough = AddExactly(Wrapped(-from), Wrapped(to));
  auto turn = AddExactly(Wrapped(rough.value), rough.error);
  if (turn.value == 0 || std::abs(turn.value) == kEastmost) {
    turn.value =
      std::copysign(turn.value, turn.error == 0 ? to - from : -turn.error);
  }
  return turn;
}

double Rounded(double degrees) noexcept {
  constexpr double kNearZero = 1.0 / 16;
  const auto size = std::abs(degrees);
  const auto rest = kNearZero - size;
  return std::copysign(rest > 0 ? kNearZero - rest : size, degrees);
}

Direction OfTurn(const ExactSum& turn) noexcept {
  const auto quarters = std::rint(turn.value / 90);
  const auto rest = Rounded(turn.value - quarters * 90 + turn.error);
  const auto [sin, cos] = OfRadians(rest * (pi / 180));
  auto direction = [&] -> Direction {
    switch (std::isnan(quarters) ? 0 : static_cast<int>(quarters) & 3) {
      case 0:
        return {sin, cos};
      case 1:
        return {cos, 0 - sin};
      case 2:
        return {-sin, 0 - cos};
      default:
        return {-cos, sin + 0.0};
    }
  }();
  if (direction.sin == 0) {
    direction.sin = std::copysign(direction.sin, turn.value);
  }
  return direction;
}

double Astroid(double x, double y) noexcept {
  const auto p = Square(x);
  const auto q = Square(y);
  const auto r = (p + q - 1) / 6;
  SDB_ASSERT(q != 0 || r > 0);
  const auto s = p * q / 4;
  const auto r2 = Square(r);
  const auto r3 = r * r2;
  const auto discriminant = s * (s + 2 * r3);
  auto u = r;
  if (discriminant >= 0) {
    auto t3 = s + r3;
    t3 += t3 < 0 ? -std::sqrt(discriminant) : std::sqrt(discriminant);
    const auto t = std::cbrt(t3);
    u += t + (t != 0 ? r2 / t : 0);
  } else {
    const auto angle = std::atan2(std::sqrt(-discriminant), -(s + r3));
    u += 2 * r * std::cos(angle / 3);
  }
  const auto v = std::sqrt(Square(u) + q);
  const auto uv = u < 0 ? q / (v - u) : u + v;
  const auto w = (uv - q) / (2 * v);
  return uv / (std::sqrt(uv + Square(w)) + w);
}

}  // namespace

Direction Direction::OfDegrees(double degrees) noexcept {
  return OfTurn({Wrapped(degrees), 0});
}

double Direction::Degrees() const noexcept {
  const bool steep = std::abs(sin) > std::abs(cos);
  const auto y = steep ? cos : sin;
  const auto x = steep ? sin : cos;
  const auto angle = std::atan2(y, std::abs(x)) / (pi / 180);
  if (steep) {
    return std::signbit(x) ? -90 + angle : 90 - angle;
  }
  return std::signbit(x) ? std::copysign(kEastmost, y) - angle : angle;
}

std::optional<Spheroid> Spheroid::Read(std::string_view text) {
  constexpr std::string_view kName = "SPHEROID";
  text = absl::StripAsciiWhitespace(text);
  if (!absl::StartsWithIgnoreCase(text, kName)) {
    return std::nullopt;
  }
  text.remove_prefix(kName.size());
  const bool is_closed =
    (absl::ConsumePrefix(&text, "[") && absl::ConsumeSuffix(&text, "]")) ||
    (absl::ConsumePrefix(&text, "(") && absl::ConsumeSuffix(&text, ")"));
  const std::vector<std::string_view> parts = absl::StrSplit(text, ',');
  double radius = 0;
  double inverse = 0;
  if (!is_closed || parts.size() < 3 || !absl::SimpleAtod(parts[1], &radius) ||
      !absl::SimpleAtod(parts[2], &inverse) || !(radius > 0) ||
      !std::isfinite(radius) || !(inverse == 0 || inverse > 1)) {
    return std::nullopt;
  }
  return Spheroid{radius, inverse == 0 ? 0 : 1 / inverse};
}

Spheroid::Spheroid(double equatorial_radius, double flattening) noexcept
  : _a{equatorial_radius},
    _f{flattening},
    _f1{1 - _f},
    _e2{_f * (2 - _f)},
    _ep2{_e2 / Square(_f1)},
    _n{_f / (2 - _f)},
    _b{_a * _f1},
    _c2{(Square(_a) +
         Square(_b) *
           (_e2 == 0 ? 1 : std::atanh(std::sqrt(_e2)) / std::sqrt(_e2))) /
        2},
    _short_arc{0.1 * kRootEpsilon /
               std::sqrt(std::max(0.001, _f) * (1 - _f / 2) / 2)} {
  Table a3{kA3};
  Table c3{kC3};
  Table c4{kC4};
  size_t at = 0;
  for (int j = kOrder - 1; j >= 0; --j) {
    _a3[at++] = a3.Next(std::min(kOrder - j - 1, j), _n);
  }
  at = 0;
  for (int l = 1; l < kOrder; ++l) {
    for (int j = kOrder - 1; j >= l; --j) {
      _c3[at++] = c3.Next(std::min(kOrder - j - 1, j), _n);
    }
  }
  at = 0;
  for (int l = 0; l < kOrder; ++l) {
    for (int j = kOrder - 1; j >= l; --j) {
      _c4[at++] = c4.Next(kOrder - j - 1, _n);
    }
  }
}

const Spheroid& Spheroid::Wgs84() {
  static const Spheroid kSpheroid{6378137, 1 / 298.257223563};
  return kSpheroid;
}

double Spheroid::Surface() const noexcept { return 4 * pi * _c2; }

double Spheroid::A3(double expansion) const noexcept {
  return Polynomial(_a3.data(), kOrder - 1, expansion);
}

void Spheroid::C3(double expansion, Series& series) const noexcept {
  auto power = 1.0;
  const auto* coefficients = _c3.data();
  for (int l = 1; l < kOrder; ++l) {
    const auto order = kOrder - l - 1;
    power *= expansion;
    series[l] = power * Polynomial(coefficients, order, expansion);
    coefficients += order + 1;
  }
}

void Spheroid::C4(double expansion, Series& series) const noexcept {
  auto power = 1.0;
  const auto* coefficients = _c4.data();
  for (int l = 0; l < kOrder; ++l) {
    const auto order = kOrder - l - 1;
    series[l] = power * Polynomial(coefficients, order, expansion);
    coefficients += order + 1;
    power *= expansion;
  }
}

Spheroid::Position Spheroid::At(double longitude,
                                double latitude) const noexcept {
  const auto rounded = Rounded(latitude);
  const auto [sin, cos] = Direction::OfDegrees(rounded);
  auto reduced = Unit({sin * _f1, cos});
  reduced.cos = std::max(kTiny, reduced.cos);
  return {longitude, rounded, reduced,
          std::sqrt(1 + _ep2 * Square(reduced.sin))};
}

double Spheroid::ReducedLength(const Ends& ends,
                               const Arc& arc) const noexcept {
  Series lengths;
  Series series;
  Fourier(kC1, arc.expansion, lengths);
  Fourier(kC2, arc.expansion, series);
  const auto a1 = LengthScale(arc.expansion);
  const auto a2 = ReducedScale(arc.expansion);
  for (int l = 1; l <= kOrder; ++l) {
    series[l] = a1 * lengths[l] - a2 * series[l];
  }
  const auto j12 = (a1 - a2) * arc.length +
                   SeriesBetween<true, kOrder>(arc.from, arc.to, series);
  return ends.second_stretch * (arc.from.cos * arc.to.sin) -
         ends.first_stretch * (arc.from.sin * arc.to.cos) -
         arc.from.cos * arc.to.cos * j12;
}

Spheroid::Guess Spheroid::Start(const Ends& ends) const noexcept {
  const auto [sin1, cos1] = ends.first;
  const auto [sin2, cos2] = ends.second;
  const auto sin_apart = sin2 * cos1 - cos2 * sin1;
  const auto cos_apart = cos2 * cos1 + sin2 * sin1;
  const auto sin_sum = sin2 * cos1 + cos2 * sin1;
  const bool near =
    cos_apart >= 0 && sin_apart < 0.5 && cos2 * ends.longitude < 0.5;
  Guess guess{.first = {}, .second = {}, .arc = -1, .stretch = 0};
  auto omega = ends.turn;
  if (near) {
    auto middle = Square(sin1 + sin2);
    middle /= middle + Square(cos1 + cos2);
    guess.stretch = std::sqrt(1 + _ep2 * middle);
    omega = OfRadians(ends.longitude / (_f1 * guess.stretch));
  }
  const auto bend = cos2 * sin1 * Square(omega.sin);
  Direction first{cos2 * omega.sin, omega.cos >= 0
                                      ? sin_apart + bend / (1 + omega.cos)
                                      : sin_sum - bend / (1 - omega.cos)};
  const auto sin_arc = std::sqrt(Square(first.sin) + Square(first.cos));
  const auto cos_arc = sin1 * sin2 + cos1 * cos2 * omega.cos;
  if (near && sin_arc < _short_arc) {
    guess.second =
      Unit({cos1 * omega.sin,
            sin_apart - cos1 * sin2 *
                          (omega.cos >= 0 ? Square(omega.sin) / (1 + omega.cos)
                                          : 1 - omega.cos)});
    guess.arc = std::atan2(sin_arc, cos_arc);
  } else if (_n <= 0.1 && cos_arc < 0 && sin_arc < 6 * _n * pi * Square(cos1)) {
    const auto rest = std::atan2(-ends.turn.sin, -ends.turn.cos);
    const auto longitude_scale =
      _f * cos1 * A3(ExpansionOf(Square(sin1) * _ep2)) * pi;
    const auto x = rest / longitude_scale;
    const auto y = sin_sum / (longitude_scale * cos1);
    if (y > -kStrip && x > -1 - kCut) {
      first.sin = std::min(1.0, -x);
      first.cos = -std::sqrt(1 - Square(first.sin));
    } else {
      const auto k = Astroid(x, y);
      const auto [sin, cos] = OfRadians(longitude_scale * (-x * k / (1 + k)));
      first = {cos2 * sin, sin_sum - cos2 * sin1 * Square(sin) / (1 + cos)};
    }
  }
  guess.first = first.sin <= 0 ? Direction{1, 0} : Unit(first);
  return guess;
}

Spheroid::Arc Spheroid::Follow(const Ends& ends,
                               Direction first) const noexcept {
  const auto [sin1, cos1] = ends.first;
  const auto [sin2, cos2] = ends.second;
  if (sin1 == 0 && first.cos == 0) {
    first.cos = -kTiny;
  }
  const Direction equator{first.sin * cos1,
                          std::hypot(first.cos, first.sin * sin1)};
  const bool same_height = cos2 == cos1;
  Arc arc;
  arc.second = {
    same_height ? first.sin : equator.sin / cos2,
    same_height && std::abs(sin2) == -sin1
      ? std::abs(first.cos)
      : std::sqrt(Square(first.cos * cos1) +
                  (cos1 < -sin1 ? (cos2 - cos1) * (cos1 + cos2)
                                : (sin1 - sin2) * (sin1 + sin2))) /
          cos2,
  };
  const Direction omega1{equator.sin * sin1, first.cos * cos1};
  const Direction omega2{equator.sin * sin2, arc.second.cos * cos2};
  arc.from = Unit({sin1, omega1.cos});
  arc.to = Unit({sin2, omega2.cos});
  arc.length = ArcBetween(arc.from, arc.to);
  const auto sin_omega =
    std::max(0.0, omega1.cos * omega2.sin - omega1.sin * omega2.cos) + 0.0;
  const auto cos_omega = omega1.cos * omega2.cos + omega1.sin * omega2.sin;
  const auto eta =
    std::atan2(sin_omega * ends.turn.cos - cos_omega * ends.turn.sin,
               cos_omega * ends.turn.cos + sin_omega * ends.turn.sin);
  arc.expansion = ExpansionOf(Square(equator.cos) * _ep2);
  Series series;
  C3(arc.expansion, series);
  arc.excess =
    -_f * A3(arc.expansion) * equator.sin *
    (arc.length + SeriesBetween<true, kOrder - 1>(arc.from, arc.to, series));
  arc.miss = eta + arc.excess;
  return arc;
}

double Spheroid::Slope(const Ends& ends, const Arc& arc) const noexcept {
  if (arc.second.cos == 0) {
    return -2 * _f1 * ends.first_stretch / ends.first.sin;
  }
  return ReducedLength(ends, arc) * (_f1 / (arc.second.cos * ends.second.cos));
}

Spheroid::Arc Spheroid::Solve(const Ends& ends,
                              Direction& first) const noexcept {
  Direction low{kTiny, 1};
  Direction high{kTiny, -1};
  bool converged = false;
  bool bisected = false;
  for (int step = 0;; ++step) {
    const auto arc = Follow(ends, first);
    if (bisected || !(std::abs(arc.miss) >= (converged ? 8 : 1) * kEpsilon) ||
        step == kSteps) {
      return arc;
    }
    const auto cotangent = first.cos / first.sin;
    if (arc.miss > 0 &&
        (step > kNewtonSteps || cotangent > high.cos / high.sin)) {
      high = first;
    } else if (arc.miss < 0 &&
               (step > kNewtonSteps || cotangent < low.cos / low.sin)) {
      low = first;
    }
    if (step < kNewtonSteps) {
      const auto slope = Slope(ends, arc);
      const auto turn = -arc.miss / slope;
      if (slope > 0 && std::abs(turn) < pi) {
        if (const auto next = Sum(first, OfRadians(turn)); next.sin > 0) {
          first = Unit(next);
          converged = std::abs(arc.miss) <= 16 * kEpsilon;
          continue;
        }
      }
    }
    first = Unit({(low.sin + high.sin) / 2, (low.cos + high.cos) / 2});
    converged = false;
    bisected =
      std::abs(low.sin - first.sin) + (low.cos - first.cos) < kEpsilon ||
      std::abs(first.sin - high.sin) + (first.cos - high.cos) < kEpsilon;
  }
}

Spheroid::Geodesic Spheroid::Connect(const Position& from, const Position& to,
                                     bool with_area) const noexcept {
  auto turn = TurnBetween(from.longitude, to.longitude);
  const auto eastward = turn.value;
  const auto east = std::signbit(turn.value) ? -1.0 : 1.0;
  turn.value *= east;
  turn.error *= east;

  const bool swapped =
    std::abs(from.latitude) < std::abs(to.latitude) || std::isnan(to.latitude);
  const auto& high = swapped ? to : from;
  const auto& low = swapped ? from : to;
  const auto swap = swapped ? -1.0 : 1.0;
  const auto north = std::signbit(high.latitude) ? 1.0 : -1.0;
  Ends ends{
    .first = {high.reduced.sin * north, high.reduced.cos},
    .first_stretch = high.stretch,
    .second = {low.reduced.sin * north, low.reduced.cos},
    .second_stretch = low.stretch,
    .longitude = turn.value * (pi / 180),
    .turn = OfTurn(turn),
  };
  if (ends.first.cos < -ends.first.sin) {
    if (ends.second.cos == ends.first.cos) {
      ends.second.sin = std::copysign(ends.first.sin, ends.second.sin);
      ends.second_stretch = ends.first_stretch;
    }
  } else if (std::abs(ends.second.sin) == -ends.first.sin) {
    ends.second.cos = ends.first.cos;
  }

  Geodesic geodesic{.length = 0,
                    .start = {0, 0},
                    .end = {0, 0},
                    .area = 0,
                    .eastward = eastward};
  auto& [length, start, end, area, _] = geodesic;
  const bool meridian = std::abs(high.latitude) == 90 || ends.turn.sin == 0;
  Direction omega{0, 0};
  if (meridian) {
    start = ends.turn;
    end = {0, 1};
    const Direction arc_start{ends.first.sin, start.cos * ends.first.cos};
    const auto arc = ArcBetween(arc_start, ends.second);
    length = _b * SurfaceLength(_n, arc, arc_start, ends.second);
    if (arc < 3 * kTiny || (arc < kEpsilon && length < 0)) {
      length = 0;
    }
  } else if (ends.first.sin == 0 &&
             (kEastmost - turn.value) - turn.error >= _f * kEastmost) {
    start = {1, 0};
    end = {1, 0};
    length = _a * ends.longitude;
    omega = OfRadians(ends.longitude / _f1);
  } else {
    const auto guess = Start(ends);
    start = guess.first;
    if (guess.arc >= 0) {
      end = guess.second;
      length = guess.arc * _b * guess.stretch;
      omega = OfRadians(ends.longitude / (_f1 * guess.stretch));
    } else {
      const auto arc = Solve(ends, start);
      end = arc.second;
      length = _b * SurfaceLength(arc.expansion, arc.length, arc.from, arc.to);
      if (with_area) {
        const auto [sin, cos] = OfRadians(arc.excess);
        omega = {ends.turn.sin * cos - ends.turn.cos * sin,
                 ends.turn.cos * cos + ends.turn.sin * sin};
      }
    }
  }
  length += 0.0;

  if (with_area) {
    const Direction equator{start.sin * ends.first.cos,
                            std::hypot(start.cos, start.sin * ends.first.sin)};
    if (equator.cos != 0 && equator.sin != 0) {
      const auto arc_start = Unit({ends.first.sin, start.cos * ends.first.cos});
      const auto arc_end = Unit({ends.second.sin, end.cos * ends.second.cos});
      Series series;
      C4(ExpansionOf(Square(equator.cos) * _ep2), series);
      area = Square(_a) * equator.cos * equator.sin * _e2 *
             SeriesBetween<false, kOrder>(arc_start, arc_end, series);
    }
    const auto turned = [&] {
      if (!meridian && omega.cos > -0.7071 &&
          ends.second.sin - ends.first.sin < 1.75) {
        const auto first = 1 + ends.first.cos;
        const auto second = 1 + ends.second.cos;
        return 2 * std::atan2(
                     omega.sin *
                       (ends.first.sin * second + ends.second.sin * first),
                     (1 + omega.cos) *
                       (ends.first.sin * ends.second.sin + first * second));
      }
      const auto sin = end.sin * start.cos - end.cos * start.sin;
      const auto cos = end.cos * start.cos + end.sin * start.sin;
      return sin == 0 && cos < 0 ? std::atan2(kTiny * start.cos, -1.0)
                                 : std::atan2(sin, cos);
    }();
    area = (area + _c2 * turned) * east * north + 0.0;
  }

  if (swapped) {
    std::swap(start, end);
  }
  start = {start.sin * east, start.cos * swap * north};
  end = {end.sin * east, end.cos * swap * north};
  return geodesic;
}

GeodesicLine::GeodesicLine(const Spheroid& spheroid,
                           const Spheroid::Position& from,
                           Direction azimuth) noexcept
  : _b{spheroid._b},
    _f{spheroid._f},
    _f1{spheroid._f1},
    _longitude{from.longitude} {
  const auto [sin, cos] = from.reduced;
  _equator = {azimuth.sin * cos, std::hypot(azimuth.cos, azimuth.sin * sin)};
  _from_longitude = {_equator.sin * sin,
                     sin != 0 || azimuth.cos != 0 ? cos * azimuth.cos : 1};
  _from = Unit({sin, _from_longitude.cos});
  _k2 = Square(_equator.cos) * spheroid._ep2;
  const auto expansion = ExpansionOf(_k2);
  _a1 = LengthScale(expansion);
  Fourier(kC1, expansion, _c1);
  Fourier(kC1p, expansion, _c1p);
  spheroid.C3(expansion, _c3);
  _b1 = SeriesAt<true, Spheroid::kOrder>(_from, _c1);
  _tau = Sum(_from, OfRadians(_b1));
  _a3 = -_f * _equator.sin * spheroid.A3(expansion);
  _b3 = SeriesAt<true, Spheroid::kOrder - 1>(_from, _c3);
}

GeodesicLine::Reached GeodesicLine::Reach(double distance) const noexcept {
  const auto tau = distance / (_b * _a1);
  const auto reverted =
    SeriesAt<true, Spheroid::kOrder>(Sum(_tau, OfRadians(tau)), _c1p);
  auto arc = tau - (-reverted - _b1);
  auto to = Sum(_from, OfRadians(arc));
  if (_f > 0.01) {
    const auto correction = SeriesAt<true, Spheroid::kOrder>(to, _c1);
    const auto error = _a1 * (arc + (correction - _b1)) - distance / _b;
    arc -= error / std::sqrt(1 + _k2 * Square(to.sin));
    to = Sum(_from, OfRadians(arc));
  }
  return {arc, to};
}

GeodesicLine::Spread GeodesicLine::SpreadAt(double distance) const noexcept {
  const auto [arc, to] = Reach(distance);
  const auto expansion = ExpansionOf(_k2);
  const auto a2 = ReducedScale(expansion);
  Spheroid::Series series;
  Fourier(kC2, expansion, series);
  for (int l = 1; l <= Spheroid::kOrder; ++l) {
    series[l] = _a1 * _c1[l] - a2 * series[l];
  }
  const auto j12 =
    (_a1 - a2) * arc + SeriesBetween<true, Spheroid::kOrder>(_from, to, series);
  const auto stretch1 = std::sqrt(1 + _k2 * Square(_from.sin));
  const auto stretch2 = std::sqrt(1 + _k2 * Square(to.sin));
  const auto t =
    _k2 * (to.sin - _from.sin) * (to.sin + _from.sin) / (stretch1 + stretch2);
  return {
    .reduced_length =
      _b * (stretch2 * (_from.cos * to.sin) - stretch1 * (_from.sin * to.cos) -
            _from.cos * to.cos * j12),
    .scale = std::cos(arc) + (t * to.sin - to.cos * j12) * _from.sin / stretch1,
  };
}

GeodesicLine::Stop GeodesicLine::At(double distance) const noexcept {
  auto [arc, to] = Reach(distance);
  auto cos_latitude = std::hypot(_equator.sin, _equator.cos * to.cos);
  if (cos_latitude == 0) {
    cos_latitude = to.cos = kTiny;
  }
  const Direction to_longitude{_equator.sin * to.sin, to.cos};
  const auto omega = std::atan2(to_longitude.sin * _from_longitude.cos -
                                  to_longitude.cos * _from_longitude.sin,
                                to_longitude.cos * _from_longitude.cos +
                                  to_longitude.sin * _from_longitude.sin);
  const auto longitude =
    omega + _a3 * (arc + (SeriesAt<true, Spheroid::kOrder - 1>(to, _c3) - _b3));
  return {
    .longitude = Wrapped(Wrapped(_longitude) + Wrapped(longitude / (pi / 180))),
    .latitude = Direction{_equator.cos * to.sin, _f1 * cos_latitude}.Degrees(),
    .azimuth = {_equator.sin, _equator.cos * to.cos},
  };
}

}  // namespace irs::geo
