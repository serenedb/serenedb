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

#include "iresearch/utils/geo/projections/latitudes.hpp"

#include <span>
#include <utility>

namespace irs::geo {
namespace {

constexpr double kRectifyingToGeographic[] = {
  3.0 / 2,      -27.0 / 32,      269.0 / 512,   21.0 / 16,
  -55.0 / 32,   6759.0 / 4096,   151.0 / 96,    -417.0 / 128,
  1097.0 / 512, -15543.0 / 2560, 8011.0 / 2560, 293393.0 / 61440,
};

constexpr double kGeographicToRectifying[] = {
  -3.0 / 2,    9.0 / 16,     -3.0 / 32,     15.0 / 16,
  -15.0 / 32,  135.0 / 2048, -35.0 / 48,    105.0 / 256,
  315.0 / 512, -189.0 / 512, -693.0 / 1280, 1001.0 / 2048,
};

constexpr double kConformalToGeographic[] = {
  2.0,          -2.0 / 3,         -2.0,
  116.0 / 45,   26.0 / 45,        -2854.0 / 675,
  7.0 / 3,      -8.0 / 5,         -227.0 / 45,
  2704.0 / 315, 2323.0 / 945,     56.0 / 15,
  -136.0 / 35,  -1262.0 / 105,    73814.0 / 2835,
  4279.0 / 630, -332.0 / 35,      -399572.0 / 14175,
  4174.0 / 315, -144838.0 / 6237, 601676.0 / 22275,
};

constexpr double kAuthalicToGeographic[] = {
  4.0 / 3,
  4.0 / 45,
  -16.0 / 35,
  -2582.0 / 14175,
  60136.0 / 467775,
  28112932.0 / 212837625,
  46.0 / 45,
  152.0 / 945,
  -11966.0 / 14175,
  -21016.0 / 51975,
  251310128.0 / 638512875,
  3044.0 / 2835,
  3802.0 / 14175,
  -94388.0 / 66825,
  -8797648.0 / 10945935,
  6059.0 / 4725,
  41072.0 / 93555,
  -1472637812.0 / 638512875,
  768272.0 / 467775,
  455935736.0 / 638512875,
  4210684958.0 / 1915538625,
};

constexpr double kConformalToRectifying[] = {
  1.0 / 2,
  -2.0 / 3,
  5.0 / 16,
  41.0 / 180,
  -127.0 / 288,
  7891.0 / 37800,
  13.0 / 48,
  -3.0 / 5,
  557.0 / 1440,
  281.0 / 630,
  -1983433.0 / 1935360,
  61.0 / 240,
  -103.0 / 140,
  15061.0 / 26880,
  167603.0 / 181440,
  49561.0 / 161280,
  -179.0 / 168,
  6601661.0 / 7257600,
  34729.0 / 80640,
  -3418889.0 / 1995840,
  212378941.0 / 319334400,
};

constexpr double kRectifyingToConformal[] = {
  -1.0 / 2,
  2.0 / 3,
  -37.0 / 96,
  1.0 / 360,
  81.0 / 512,
  -96199.0 / 604800,
  -1.0 / 48,
  -1.0 / 15,
  437.0 / 1440,
  -46.0 / 105,
  1118711.0 / 3870720,
  -17.0 / 480,
  37.0 / 840,
  209.0 / 4480,
  -5569.0 / 90720,
  -4397.0 / 161280,
  11.0 / 504,
  830251.0 / 7257600,
  -4583.0 / 161280,
  108847.0 / 3991680,
  -20648693.0 / 638668800,
};

constexpr double kGeographicToAuthalic[] = {
  -4.0 / 3,
  -4.0 / 45,
  88.0 / 315,
  538.0 / 4725,
  20824.0 / 467775,
  -44732.0 / 2837835,
  34.0 / 45,
  8.0 / 105,
  -2482.0 / 14175,
  -37192.0 / 467775,
  -12467764.0 / 212837625,
  -1532.0 / 2835,
  -898.0 / 14175,
  54968.0 / 467775,
  100320856.0 / 1915538625,
  6007.0 / 14175,
  24496.0 / 467775,
  -5884124.0 / 70945875,
  -23356.0 / 66825,
  -839792.0 / 19348875,
  570284222.0 / 1915538625,
};

std::span<const double> TermsOf(LatitudeSeries::Way way) noexcept {
  using enum LatitudeSeries::Way;
  switch (way) {
    case GeographicToRectifying:
      return kGeographicToRectifying;
    case RectifyingToGeographic:
      return kRectifyingToGeographic;
    case ConformalToGeographic:
      return kConformalToGeographic;
    case ConformalToRectifying:
      return kConformalToRectifying;
    case RectifyingToConformal:
      return kRectifyingToConformal;
    case GeographicToAuthalic:
      return kGeographicToAuthalic;
    case AuthalicToGeographic:
      return kAuthalicToGeographic;
  }
}

double Third(double flattening) noexcept {
  return flattening / (2 - flattening);
}

}  // namespace

LatitudeSeries::LatitudeSeries(Way way, double flattening) noexcept {
  const auto terms = TermsOf(way);
  constexpr size_t kEvenTerms = 12;
  const auto n = Third(flattening);
  const bool is_even = terms.size() == kEvenTerms;
  const auto x = is_even ? n * n : n;
  const auto* from = terms.data();
  auto power = n;
  for (size_t at = 0; at != _terms.size(); ++at) {
    const auto most = _terms.size() - 1 - at;
    const auto count = (is_even ? most / 2 : most) + 1;
    double sum = 0;
    for (auto term = count; term-- != 0;) {
      sum = sum * x + from[term];
    }
    _terms[at] = power * sum;
    from += count;
    power *= n;
  }
}

Figure::Figure(double flattening) noexcept
  : _e2{flattening * (2 - flattening)},
    _e{std::sqrt(_e2)},
    _polar{Authalic(1)},
    _conformal{LatitudeSeries::Way::ConformalToGeographic, flattening},
    _to_authalic{LatitudeSeries::Way::GeographicToAuthalic, flattening},
    _authalic{LatitudeSeries::Way::AuthalicToGeographic, flattening} {
  double before = 0;
  double term = _e;
  double grown = _e;
  double power = 1;
  for (auto& shift : _shift) {
    shift = term * grown;
    grown *= _e2;
    const auto next =
      ((2 * power * power + _e2) * term - (power - 2) * (power - 1) * before) /
      ((power + 1) * (power + 2));
    before = std::exchange(term, next);
    power += 2;
  }
}

MeridianArc::MeridianArc(double flattening) noexcept
  : _rectifying{LatitudeSeries::Way::GeographicToRectifying, flattening},
    _geographic{LatitudeSeries::Way::RectifyingToGeographic, flattening} {
  const auto n = Third(flattening);
  const auto n2 = n * n;
  _radius = (1 + n2 * (1.0 / 4 + n2 * (1.0 / 64 + n2 / 256))) / (1 + n);
}

}  // namespace irs::geo
