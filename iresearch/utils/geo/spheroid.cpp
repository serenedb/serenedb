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
#include "iresearch/utils/geo/precise.hpp"

namespace irs::geo {
namespace {

using std::numbers::pi;

constexpr double kEpsilon = std::numeric_limits<double>::epsilon();
constexpr double kRootEpsilon = 0x1p-26;
constexpr double kStrip = 200 * kEpsilon;
constexpr double kCut = 1000 * kRootEpsilon;
constexpr double kSmall = 0x1p-60;
constexpr double kShortChord = 1e-3;
constexpr double kCertain = 1.5e-14;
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

double Horner(const double* coefficients, int order, double x) noexcept {
  auto y = *coefficients++;
  while (order-- > 0) {
    y = y * x + *coefficients++;
  }
  return y;
}

template<size_t N>
IRS_FORCE_INLINE double HighestFirst(const double* coefficients,
                                     double x) noexcept {
  std::array<double, N> terms;
  for (size_t at = 0; at != N; ++at) {
    terms[at] = coefficients[N - 1 - at];
  }
  return Polynomial(x, terms);
}

template<size_t N>
IRS_FORCE_INLINE double SumOfWaves(
  const Turn& arc, double middle,
  const std::array<double, N>& heights) noexcept {
  double sum = 0;
  double sin = arc.sin;
  double sin_before = 0;
  double cos = middle;
  double cos_before = 1;
  for (const auto height : heights) {
    sum += height * sin * cos;
    sin_before = std::exchange(sin, 2 * arc.cos * sin - sin_before);
    cos_before = std::exchange(cos, 2 * middle * cos - cos_before);
  }
  return 2 * sum;
}

class Table {
 public:
  explicit Table(const double* next) noexcept : _next{next} {}

  double Next(int order, double x, double factor = 1) noexcept {
    const auto value = factor * Horner(_next, order, x);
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
double SeriesAt(const Turn& angle, const Spheroid::Series& series) noexcept {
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
double SeriesBetween(const Turn& from, const Turn& to,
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

double LengthOf(double x, double y) noexcept {
  return std::sqrt(Square(x) + Square(y));
}

Turn Unit(const Turn& direction) noexcept {
  const auto length = LengthOf(direction.sin, direction.cos);
  return {direction.sin / length, direction.cos / length};
}

Turn Sum(const Turn& left, const Turn& right) noexcept {
  return {left.sin * right.cos + left.cos * right.sin,
          left.cos * right.cos - left.sin * right.sin};
}

double ArcBetween(const Turn& from, const Turn& to) noexcept {
  return Arctangent(std::max(0.0, from.cos * to.sin - from.sin * to.cos) + 0.0,
                    from.cos * to.cos + from.sin * to.sin);
}

double SurfaceLength(double expansion, double arc, const Turn& from,
                     const Turn& to) noexcept {
  Spheroid::Series series;
  Fourier(kC1, expansion, series);
  return LengthScale(expansion) *
         (arc + SeriesBetween<true, Spheroid::kOrder>(from, to, series));
}

Precise TurnBetween(double from, double to) noexcept {
  const auto rough = Precise::Sum(Wrapped(-from), Wrapped(to));
  auto turn = Precise::Sum(Wrapped(rough.high), rough.low);
  if (turn.high == 0 || std::abs(turn.high) == kEastmost) {
    turn.high = std::copysign(turn.high, turn.low == 0 ? to - from : -turn.low);
  }
  return turn;
}

double Rounded(double degrees) noexcept {
  constexpr double kNearZero = 1.0 / 16;
  const auto size = std::abs(degrees);
  const auto rest = kNearZero - size;
  return std::copysign(rest > 0 ? kNearZero - rest : size, degrees);
}

Turn OfTurn(const Precise& turn) noexcept {
  SDB_ASSERT(!(turn.high < 0) && !(turn.high > kEastmost));
  const auto quarters = std::rint(turn.high / 90);
  const auto rest = Rounded(turn.high - quarters * 90 + turn.low);
  const auto [sin, cos] = Turn{rest * kRadian};
  if (quarters == 1) {
    return {cos, 0 - sin};
  }
  return quarters == 2 ? Turn{0 - sin, 0 - cos} : Turn{sin, cos};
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
    const auto angle = Arctangent(std::sqrt(-discriminant), -(s + r3));
    u += 2 * r * std::cos(angle / 3);
  }
  const auto v = std::sqrt(Square(u) + q);
  const auto uv = u < 0 ? q / (v - u) : u + v;
  const auto w = (uv - q) / (2 * v);
  return uv / (std::sqrt(uv + Square(w)) + w);
}

}  // namespace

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
  return Horner(_a3.data(), kOrder - 1, expansion);
}

void Spheroid::C3(double expansion, Series& series) const noexcept {
  auto power = 1.0;
  const auto* coefficients = _c3.data();
  for (int l = 1; l < kOrder; ++l) {
    const auto order = kOrder - l - 1;
    power *= expansion;
    series[l] = power * Horner(coefficients, order, expansion);
    coefficients += order + 1;
  }
}

void Spheroid::C4(double expansion, Series& series) const noexcept {
  auto power = 1.0;
  const auto* coefficients = _c4.data();
  for (int l = 0; l < kOrder; ++l) {
    const auto order = kOrder - l - 1;
    series[l] = power * Horner(coefficients, order, expansion);
    coefficients += order + 1;
    power *= expansion;
  }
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
    omega = Turn{ends.longitude / (_f1 * guess.stretch)};
  }
  const auto bend = cos2 * sin1 * Square(omega.sin);
  Turn first{cos2 * omega.sin, omega.cos >= 0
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
    guess.arc = Arctangent(sin_arc, cos_arc);
  } else if (_n <= 0.1 && cos_arc < 0 && sin_arc < 6 * _n * pi * Square(cos1)) {
    const auto rest = Arctangent(-ends.turn.sin, -ends.turn.cos);
    const auto longitude_scale =
      _f * cos1 * A3(ExpansionOf(Square(sin1) * _ep2)) * pi;
    const auto x = rest / longitude_scale;
    const auto y = sin_sum / (longitude_scale * cos1);
    if (y > -kStrip && x > -1 - kCut) {
      first.sin = std::min(1.0, -x);
      first.cos = -std::sqrt(1 - Square(first.sin));
    } else {
      const auto k = Astroid(x, y);
      const auto [sin, cos] = Turn{longitude_scale * (-x * k / (1 + k))};
      first = {cos2 * sin, sin_sum - cos2 * sin1 * Square(sin) / (1 + cos)};
    }
  }
  guess.first = first.sin <= 0 ? Turn{1, 0} : Unit(first);
  return guess;
}

Spheroid::Arc Spheroid::Follow(const Ends& ends, Turn first) const noexcept {
  const auto [sin1, cos1] = ends.first;
  const auto [sin2, cos2] = ends.second;
  if (sin1 == 0 && first.cos == 0) {
    first.cos = -kTiny;
  }
  const Turn equator{first.sin * cos1, LengthOf(first.cos, first.sin * sin1)};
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
  const Turn omega1{equator.sin * sin1, first.cos * cos1};
  const Turn omega2{equator.sin * sin2, arc.second.cos * cos2};
  arc.from = Unit({sin1, omega1.cos});
  arc.to = Unit({sin2, omega2.cos});
  arc.length = ArcBetween(arc.from, arc.to);
  const auto sin_omega =
    std::max(0.0, omega1.cos * omega2.sin - omega1.sin * omega2.cos) + 0.0;
  const auto cos_omega = omega1.cos * omega2.cos + omega1.sin * omega2.sin;
  const auto eta =
    Arctangent(sin_omega * ends.turn.cos - cos_omega * ends.turn.sin,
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

Spheroid::Arc Spheroid::Solve(const Ends& ends, Turn& first) const noexcept {
  Turn low{kTiny, 1};
  Turn high{kTiny, -1};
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
        if (const auto next = Sum(first, Turn{turn}); next.sin > 0) {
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

IRS_FORCE_INLINE Spheroid::Estimate Spheroid::Estimated(
  const Turn& from, const Turn& to, double turn) const noexcept {
  const auto sines = 2 * from.sin * to.sin;
  const auto change = [](const GreatArc& arc, double equator,
                         double per) IRS_FORCE_INLINE {
    return (arc.along - equator * equator * arc.angle.cos) * per;
  };
  const GreatArc first{from, to, turn};
  const auto further = [&] IRS_FORCE_INLINE {
    const auto per = 1 / (first.angle.sin + kTiny);
    const auto equator = first.across * per;
    const auto polar = 1 - equator * equator;
    const auto k2 = _ep2 * polar;
    const auto expansion = k2 * (0.25 - k2 * 0.125);
    const auto wave =
      _c3[4] * _ep2 / 2 * first.angle.sin * (polar * first.angle.cos - sines);
    const auto excess =
      _f * equator * (1 + _a3[4] * expansion) * (first.length + wave);
    return excess / (1 - _f * (equator * equator +
                               first.length * change(first, equator, per)));
  }();

  const auto arc = first.Further(further);
  const auto per = 1 / (arc.angle.sin + kTiny);
  const auto equator = arc.across * per;
  const auto polar = std::max(1 - equator * equator, 0.0);
  const auto k2 = _ep2 * polar;
  const auto divisor = 2 * (1 + std::sqrt(1 + k2)) + k2;
  const auto not_zero = polar + kSmall;
  const auto per_both = 1 / (divisor * not_zero);
  const auto expansion = k2 * not_zero * per_both;
  const auto middle =
    std::clamp(arc.angle.cos - sines * divisor * per_both, -1.0, 1.0);
  const auto e2 = expansion * expansion;
  const auto e3 = e2 * expansion;
  const auto e4 = e2 * e2;
  const auto e5 = e4 * expansion;
  const auto excess =
    _f * equator * HighestFirst<6>(&_a3[0], expansion) *
    (arc.length +
     SumOfWaves(
       arc.angle, middle,
       std::array{expansion * HighestFirst<5>(&_c3[0], expansion),
                  e2 * HighestFirst<4>(&_c3[5], expansion),
                  e3 * HighestFirst<3>(&_c3[9], expansion),
                  e4 * HighestFirst<2>(&_c3[12], expansion), e5 * _c3[14]}));
  const auto miss = further - excess;

  constexpr std::array kScale = {1.0, 1.0 / 4, 1.0 / 64, 1.0 / 256};
  constexpr std::array kFirst = {-1.0 / 2, 3.0 / 16, -1.0 / 32};
  constexpr std::array kSecond = {-1.0 / 16, 1.0 / 32, -9.0 / 2048};
  constexpr std::array kThird = {-1.0 / 48, 3.0 / 256};
  constexpr std::array kFourth = {-5.0 / 512, 3.0 / 512};
  constexpr double kFifth = -7.0 / 1280;
  constexpr double kSixth = -7.0 / 2048;
  const auto length =
    Polynomial(e2, kScale) / (1 - expansion) *
    (arc.length + SumOfWaves(arc.angle, middle,
                             std::array{expansion * Polynomial(e2, kFirst),
                                        e2 * Polynomial(e2, kSecond),
                                        e3 * Polynomial(e2, kThird),
                                        e4 * Polynomial(e2, kFourth),
                                        e5 * kFifth, e3 * e3 * kSixth}));
  const auto by_turn = change(arc, equator, per);
  return {
    .length = _b * length - _a * miss * (equator - by_turn * miss / 2),
    .doubt = std::abs(further) <= GreatArc::kLittle
               ? miss * miss * (1 + std::abs(by_turn))
               : std::numeric_limits<double>::infinity(),
  };
}

IRS_FORCE_INLINE Spheroid::Chord Spheroid::Across(
  const Position& from, const Position& to, double degrees) const noexcept {
  constexpr double kMostDegrees = 1;
  const auto half = degrees * kRadian / 2;
  const auto half2 = Square(half);
  const auto sine =
    half * (1 - half2 / 6 * (1 - half2 / 20 * (1 - half2 / 42)));
  const auto east2 = 4 * from.reduced.cos * to.reduced.cos * Square(sine);
  const auto north2 = Square(from.reduced.cos - to.reduced.cos) +
                      Square(_f1 * (from.reduced.sin - to.reduced.sin));
  const auto chord2 = east2 + north2;
  const auto stretch = (from.stretch + to.stretch) / 2;
  const auto bend = (east2 + north2 / Square(_f1 * stretch)) / stretch;
  const auto chord = std::sqrt(chord2);
  const auto turned = bend / (chord == 0 ? 1 : chord);
  return {
    .length = _a * chord * (1 + Square(turned) / 24),
    .is_short = std::max(degrees, std::abs(from.latitude - to.latitude)) <=
                  kMostDegrees &&
                chord2 <= Square(kShortChord),
  };
}

double Spheroid::Distance(const Position& from,
                          const Position& to) const noexcept {
  const auto degrees = DegreesBetween(from, to);
  if (const auto chord = Across(from, to, degrees); chord.is_short) {
    return chord.length;
  }
  const auto [length, doubt] =
    Estimated(from.reduced, to.reduced, degrees * kRadian);
  return doubt < kCertain ? length
                          : Connect(from, to, /*with_area=*/false).length;
}

namespace {

IRS_FORCE_INLINE bool MayBeShort(double degrees, double north) noexcept {
  constexpr double kMostDegrees = 1;
  constexpr double kNearDegrees = 1.01 * kShortChord / kRadian;
  return std::max(degrees / kMostDegrees, std::abs(north) / kNearDegrees) <= 1;
}

}  // namespace

struct Spheroid::Places {
  IRS_FORCE_INLINE void Set(size_t at, const Position& place) noexcept {
    longitudes[at] = place.longitude;
    latitudes[at] = place.latitude;
    sines[at] = place.reduced.sin;
    cosines[at] = place.reduced.cos;
    stretches[at] = place.stretch;
  }
  IRS_FORCE_INLINE Position At(size_t at) const noexcept {
    return {
      longitudes[at], latitudes[at], {sines[at], cosines[at]}, stretches[at]};
  }

  std::array<double, kAtOnce + 1> longitudes;
  std::array<double, kAtOnce + 1> latitudes;
  std::array<double, kAtOnce + 1> sines;
  std::array<double, kAtOnce + 1> cosines;
  std::array<double, kAtOnce + 1> stretches;
};

template<typename FromAt, typename ToAt>
IRS_FORCE_INLINE void Spheroid::Measure(
  size_t count, const double* __restrict degrees, bool has_near,
  const FromAt& from_at, const ToAt& to_at,
  double* __restrict lengths) const noexcept {
  const auto spheroid = *this;
  std::array<bool, kAtOnce> are_short;
  size_t shorts = 0;
  for (size_t at = 0; has_near && at != count; ++at) {
    const auto chord = spheroid.Across(from_at(at), to_at(at), degrees[at]);
    lengths[at] = chord.length;
    are_short[at] = chord.is_short;
    shorts += chord.is_short;
  }
  if (shorts == count) {
    return;
  }
  std::array<double, kAtOnce> estimates;
  std::array<double, kAtOnce> doubts;
  for (size_t at = 0; at != count; ++at) {
    const auto [length, doubt] = spheroid.Estimated(
      from_at(at).reduced, to_at(at).reduced, degrees[at] * kRadian);
    estimates[at] = length;
    doubts[at] = doubt;
  }
  for (size_t at = 0; at != count; ++at) {
    if (shorts == 0 || !are_short[at]) {
      lengths[at] =
        doubts[at] < kCertain
          ? estimates[at]
          : Connect(from_at(at), to_at(at), /*with_area=*/false).length;
    }
  }
}

void Spheroid::Lengths(const double* __restrict xs, const double* __restrict ys,
                       size_t edges,
                       double* __restrict lengths) const noexcept {
  const auto spheroid = *this;
  std::array<double, kAtOnce> degrees;
  while (edges != 0) {
    const auto count = std::min(edges, kAtOnce);
    size_t near = 0;
    for (size_t at = 0; at != count; ++at) {
      degrees[at] = DegreesBetween(xs[at], xs[at + 1]);
      near += MayBeShort(degrees[at], ys[at] - ys[at + 1]);
    }
    if (near == 0) {
      std::array<double, kAtOnce> doubts;
      auto from = spheroid.At(xs[0], ys[0]);
      for (size_t at = 0; at != count; ++at) {
        const auto to = spheroid.At(xs[at + 1], ys[at + 1]);
        const auto [length, doubt] =
          spheroid.Estimated(from.reduced, to.reduced, degrees[at] * kRadian);
        lengths[at] = length;
        doubts[at] = doubt;
        from = to;
      }
      for (size_t at = 0; at != count; ++at) {
        if (!(doubts[at] < kCertain)) {
          lengths[at] = Connect(At(xs[at], ys[at]), At(xs[at + 1], ys[at + 1]),
                                /*with_area=*/false)
                          .length;
        }
      }
    } else {
      Places places;
      for (size_t at = 0; at != count + 1; ++at) {
        places.Set(at, spheroid.At(xs[at], ys[at]));
      }
      Measure(
        count, degrees.data(), /*has_near=*/true,
        [&](size_t at) IRS_FORCE_INLINE { return places.At(at); },
        [&](size_t at) IRS_FORCE_INLINE { return places.At(at + 1); }, lengths);
    }
    xs += count;
    ys += count;
    lengths += count;
    edges -= count;
  }
}

void Spheroid::Distances(std::span<const Point> from, std::span<const Point> to,
                         double* lengths) const noexcept {
  SDB_ASSERT(from.size() == 1 || from.size() == to.size());
  const auto spheroid = *this;
  const auto start = At(from[0].x, from[0].y);
  Places starts;
  Places ends;
  std::array<double, kAtOnce> degrees;
  for (size_t begin = 0; begin < to.size(); begin += kAtOnce) {
    const auto count = std::min(kAtOnce, to.size() - begin);
    for (size_t at = 0; at != count; ++at) {
      ends.Set(at, spheroid.At(to[begin + at].x, to[begin + at].y));
    }
    const auto end_at = [&](size_t at) IRS_FORCE_INLINE { return ends.At(at); };
    const auto measure = [&](const auto& start_at) IRS_FORCE_INLINE {
      size_t near = 0;
      for (size_t at = 0; at != count; ++at) {
        const Position own = start_at(at);
        const Position other = end_at(at);
        degrees[at] = DegreesBetween(own, other);
        near += MayBeShort(degrees[at], own.latitude - other.latitude);
      }
      Measure(count, degrees.data(), near != 0, start_at, end_at,
              lengths + begin);
    };
    if (from.size() == 1) {
      measure([&](size_t) IRS_FORCE_INLINE { return start; });
      continue;
    }
    for (size_t at = 0; at != count; ++at) {
      starts.Set(at, spheroid.At(from[begin + at].x, from[begin + at].y));
    }
    measure([&](size_t at) IRS_FORCE_INLINE { return starts.At(at); });
  }
}

Spheroid::Geodesic Spheroid::Connect(const Position& from, const Position& to,
                                     bool with_area) const noexcept {
  auto turn = TurnBetween(from.longitude, to.longitude);
  const auto eastward = turn.high;
  const auto east = std::signbit(turn.high) ? -1.0 : 1.0;
  turn.high *= east;
  turn.low *= east;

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
    .longitude = turn.high * kRadian,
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
  Turn omega{0, 0};
  if (meridian) {
    start = ends.turn;
    end = {0, 1};
    const Turn arc_start{ends.first.sin, start.cos * ends.first.cos};
    const auto arc = ArcBetween(arc_start, ends.second);
    length = _b * SurfaceLength(_n, arc, arc_start, ends.second);
    if (arc < 3 * kTiny || (arc < kEpsilon && length < 0)) {
      length = 0;
    }
  } else if (ends.first.sin == 0 &&
             (kEastmost - turn.high) - turn.low >= _f * kEastmost) {
    start = {1, 0};
    end = {1, 0};
    length = _a * ends.longitude;
    omega = Turn{ends.longitude / _f1};
  } else {
    const auto guess = Start(ends);
    start = guess.first;
    if (guess.arc >= 0) {
      end = guess.second;
      length = guess.arc * _b * guess.stretch;
      omega = Turn{ends.longitude / (_f1 * guess.stretch)};
    } else {
      const auto arc = Solve(ends, start);
      end = arc.second;
      length = _b * SurfaceLength(arc.expansion, arc.length, arc.from, arc.to);
      if (with_area) {
        const auto [sin, cos] = Turn{arc.excess};
        omega = {ends.turn.sin * cos - ends.turn.cos * sin,
                 ends.turn.cos * cos + ends.turn.sin * sin};
      }
    }
  }
  length += 0.0;

  if (with_area) {
    const Turn equator{start.sin * ends.first.cos,
                       LengthOf(start.cos, start.sin * ends.first.sin)};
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
        return 2 * Arctangent(
                     omega.sin *
                       (ends.first.sin * second + ends.second.sin * first),
                     (1 + omega.cos) *
                       (ends.first.sin * ends.second.sin + first * second));
      }
      const auto sin = end.sin * start.cos - end.cos * start.sin;
      const auto cos = end.cos * start.cos + end.sin * start.sin;
      return sin == 0 && cos < 0 ? Arctangent(kTiny * start.cos, -1.0)
                                 : Arctangent(sin, cos);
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
                           Turn azimuth) noexcept
  : _b{spheroid.EquatorialRadius() * (1 - spheroid.Flattening())},
    _f{spheroid.Flattening()},
    _f1{1 - spheroid.Flattening()},
    _longitude{from.longitude} {
  const auto [sin, cos] = from.reduced;
  _equator = {azimuth.sin * cos, LengthOf(azimuth.cos, azimuth.sin * sin)};
  _from_longitude = {_equator.sin * sin,
                     sin != 0 || azimuth.cos != 0 ? cos * azimuth.cos : 1};
  _from = Unit({sin, _from_longitude.cos});
  _k2 = Square(_equator.cos) * spheroid.SecondEccentricity2();
  const auto expansion = ExpansionOf(_k2);
  _a1 = LengthScale(expansion);
  Fourier(kC1, expansion, _c1);
  Fourier(kC1p, expansion, _c1p);
  spheroid.C3(expansion, _c3);
  _b1 = SeriesAt<true, Spheroid::kOrder>(_from, _c1);
  _tau = Sum(_from, Turn{_b1});
  _a3 = -_f * _equator.sin * spheroid.A3(expansion);
  _b3 = SeriesAt<true, Spheroid::kOrder - 1>(_from, _c3);
}

GeodesicLine::Reached GeodesicLine::Reach(double distance) const noexcept {
  const auto tau = distance / (_b * _a1);
  const auto reverted =
    SeriesAt<true, Spheroid::kOrder>(Sum(_tau, Turn{tau}), _c1p);
  auto arc = tau - (-reverted - _b1);
  auto to = Sum(_from, Turn{arc});
  if (_f > 0.01) {
    const auto correction = SeriesAt<true, Spheroid::kOrder>(to, _c1);
    const auto error = _a1 * (arc + (correction - _b1)) - distance / _b;
    arc -= error / std::sqrt(1 + _k2 * Square(to.sin));
    to = Sum(_from, Turn{arc});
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
  auto cos_latitude = LengthOf(_equator.sin, _equator.cos * to.cos);
  if (cos_latitude == 0) {
    cos_latitude = to.cos = Spheroid::kTiny;
  }
  const Turn to_longitude{_equator.sin * to.sin, to.cos};
  const auto omega = Arctangent(to_longitude.sin * _from_longitude.cos -
                                  to_longitude.cos * _from_longitude.sin,
                                to_longitude.cos * _from_longitude.cos +
                                  to_longitude.sin * _from_longitude.sin);
  const auto longitude =
    omega + _a3 * (arc + (SeriesAt<true, Spheroid::kOrder - 1>(to, _c3) - _b3));
  return {
    .longitude = Wrapped(Wrapped(_longitude) + Wrapped(longitude / kRadian)),
    .latitude = Turn{_equator.cos * to.sin, _f1 * cos_latitude}.Degrees(),
    .azimuth = {_equator.sin, _equator.cos * to.cos},
  };
}

}  // namespace irs::geo
