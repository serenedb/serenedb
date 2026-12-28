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

#include "iresearch/utils/geo/projection.hpp"

#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>
#include <system_error>

namespace irs::geo {
namespace {

constexpr double kDegree = std::numbers::pi / 180;
constexpr double kHalfPi = std::numbers::pi / 2;
constexpr double kGrs80 = 1 / 298.257222101;
constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();

using Kind = ProjectionSpec::Kind;

ProjectionSpec Utm(uint32_t zone, bool is_south, double flattening) noexcept {
  ProjectionSpec spec;
  spec.kind = Kind::TransverseMercator;
  spec.flattening = flattening;
  spec.longitude = 6.0 * zone - 183;
  spec.scale = 0.9996;
  spec.easting = 500000;
  spec.northing = is_south ? 10000000 : 0;
  return spec;
}

struct UtmZones {
  uint32_t first_srid;
  uint32_t first_zone;
  uint32_t zones;
  bool is_south;
  bool is_grs80;
};

constexpr UtmZones kUtmZones[] = {
  {32601, 1, 60, false, false}, {32701, 1, 60, true, false},
  {25828, 28, 11, false, true}, {26901, 1, 23, false, true},
  {28346, 46, 14, true, true},  {7846, 46, 14, true, true},
  {31965, 11, 12, false, true}, {31977, 17, 9, true, true},
};

constexpr uint32_t kLonLatSrids[] = {4326, 4979, 4258, 4269, 4283, 7844,
                                     4167, 4171, 4617, 4674, 6318, 4759};

struct Named {
  uint32_t srid;
  ProjectionSpec spec;
};

constexpr double kWgs84 = 1 / 298.257223563;

constexpr ProjectionSpec Conic(Kind kind, double flattening, double longitude,
                               double latitude, double first, double second,
                               double easting, double northing) noexcept {
  return {.kind = kind,
          .flattening = flattening,
          .longitude = longitude,
          .latitude = latitude,
          .first_parallel = first,
          .second_parallel = second,
          .easting = easting,
          .northing = northing};
}

constexpr ProjectionSpec Azimuthal(double flattening, double longitude,
                                   double latitude, double easting = 0,
                                   double northing = 0) noexcept {
  return {.kind = Kind::LambertAzimuthal,
          .flattening = flattening,
          .longitude = longitude,
          .latitude = latitude,
          .easting = easting,
          .northing = northing};
}

constexpr ProjectionSpec Polar(double pole, double longitude,
                               double true_scale) noexcept {
  return {.kind = Kind::PolarStereographic,
          .longitude = longitude,
          .latitude = pole,
          .true_scale = true_scale};
}

constexpr ProjectionSpec UniversalPolar(double pole,
                                        double longitude) noexcept {
  return {.kind = Kind::PolarStereographic,
          .longitude = longitude,
          .latitude = pole,
          .scale = 0.994,
          .easting = 2000000,
          .northing = 2000000};
}

constexpr ProjectionSpec WebMercator() noexcept {
  return {.kind = Kind::Mercator, .flattening = 0};
}

constexpr Named kNamed[] = {
  {3857, WebMercator()},
  {3785, WebMercator()},
  {900913, WebMercator()},
  {102100, WebMercator()},
  {102113, WebMercator()},
  {3395, {.kind = Kind::Mercator}},
  {3832, {.kind = Kind::Mercator, .longitude = 150}},
  {3994, {.kind = Kind::Mercator, .longitude = 100, .true_scale = -41}},
  {4087, {.kind = Kind::Equirectangular}},
  {32662, {.kind = Kind::Equirectangular}},
  {2193,
   {.kind = Kind::TransverseMercator,
    .flattening = kGrs80,
    .longitude = 173,
    .scale = 0.9996,
    .easting = 1600000,
    .northing = 10000000}},
  {2154, Conic(Kind::LambertConic, kGrs80, 3, 46.5, 49, 44, 700000, 6600000)},
  {3034, Conic(Kind::LambertConic, kGrs80, 10, 52, 35, 65, 4000000, 2800000)},
  {3112, Conic(Kind::LambertConic, kGrs80, 134, 0, -18, -36, 0, 0)},
  {3347, Conic(Kind::LambertConic, kGrs80, -(91 + 52 / 60.0), 63.390675, 49, 77,
               6200000, 3000000)},
  {3348, Conic(Kind::LambertConic, kGrs80, -(91 + 52 / 60.0), 63.390675, 49, 77,
               6200000, 3000000)},
  {3978, Conic(Kind::LambertConic, kGrs80, -95, 49, 49, 77, 0, 0)},
  {5070, Conic(Kind::AlbersConic, kGrs80, -96, 23, 29.5, 45.5, 0, 0)},
  {6350, Conic(Kind::AlbersConic, kGrs80, -96, 23, 29.5, 45.5, 0, 0)},
  {3577, Conic(Kind::AlbersConic, kGrs80, 132, 0, -18, -36, 0, 0)},
  {9473, Conic(Kind::AlbersConic, kGrs80, 132, 0, -18, -36, 0, 0)},
  {3005, Conic(Kind::AlbersConic, kGrs80, -126, 45, 50, 58.5, 1000000, 0)},
  {3310, Conic(Kind::AlbersConic, kGrs80, -120, 0, 34, 40.5, 0, -4000000)},
  {3338, Conic(Kind::AlbersConic, kGrs80, -154, 50, 55, 65, 0, 0)},
  {102003, Conic(Kind::AlbersConic, kGrs80, -96, 37.5, 29.5, 45.5, 0, 0)},
  {102008, Conic(Kind::AlbersConic, kGrs80, -96, 40, 20, 60, 0, 0)},
  {3035, Azimuthal(kGrs80, 10, 52, 4321000, 3210000)},
  {3571, Azimuthal(kWgs84, 180, 90)},
  {3572, Azimuthal(kWgs84, -150, 90)},
  {3573, Azimuthal(kWgs84, -100, 90)},
  {3574, Azimuthal(kWgs84, -40, 90)},
  {3575, Azimuthal(kWgs84, 10, 90)},
  {3576, Azimuthal(kWgs84, 90, 90)},
  {6931, Azimuthal(kWgs84, 0, 90)},
  {6932, Azimuthal(kWgs84, 0, -90)},
  {6933, {.kind = Kind::CylindricalEqualArea, .true_scale = 30}},
  {3031, Polar(-90, 0, -71)},
  {3976, Polar(-90, 0, -70)},
  {3413, Polar(90, -45, 70)},
  {3995, Polar(90, 0, 71)},
  {3996, Polar(90, 0, 75)},
  {5041, UniversalPolar(90, 0)},
  {5042, UniversalPolar(-90, 0)},
  {32661, UniversalPolar(90, 0)},
  {32761, UniversalPolar(-90, 0)},
  {5936, UniversalPolar(90, -150)},
  {5937, UniversalPolar(90, -100)},
  {5938, UniversalPolar(90, -33)},
  {5939, UniversalPolar(90, 18)},
  {5940, UniversalPolar(90, 105)},
};

double Turned(double degrees) noexcept {
  return std::abs(degrees) <= 180 ? degrees : std::remainder(degrees, 360);
}

}  // namespace

std::optional<ProjectionSpec> ProjectionSpec::OfSrid(uint32_t srid) {
  for (const auto known : kLonLatSrids) {
    if (known == srid) {
      return ProjectionSpec{};
    }
  }
  for (const auto& [first_srid, first_zone, zones, is_south, is_grs80] :
       kUtmZones) {
    if (srid >= first_srid && srid < first_srid + zones) {
      return Utm(first_zone + srid - first_srid, is_south,
                 is_grs80 ? kGrs80 : kWgs84);
    }
  }
  for (const auto& named : kNamed) {
    if (named.srid == srid) {
      return named.spec;
    }
  }
  return std::nullopt;
}

std::optional<ProjectionSpec> ProjectionSpec::Parse(std::string_view text) {
  ProjectionSpec spec;
  std::string_view projection;
  std::optional<double> zone;
  bool is_south = false;
  std::optional<double> second;
  const auto number = [](std::string_view value) -> std::optional<double> {
    double result;
    const auto [end, error] =
      fast_float::from_chars(value.data(), value.data() + value.size(), result);
    return error == std::errc{} && end == value.data() + value.size()
             ? std::optional{result}
             : std::nullopt;
  };
  for (const auto part :
       absl::StrSplit(text, absl::ByAnyChar(" \t\n"), absl::SkipEmpty())) {
    std::string_view word = part;
    if (!word.starts_with('+')) {
      return std::nullopt;
    }
    word.remove_prefix(1);
    const auto at = word.find('=');
    const auto name = word.substr(0, at);
    const auto value =
      at == std::string_view::npos ? std::string_view{} : word.substr(at + 1);
    if (name == "proj") {
      projection = value;
      continue;
    }
    if (name == "south") {
      is_south = true;
      continue;
    }
    if (name == "no_defs" || name == "wktext" || name == "over" ||
        name == "type" || (name == "nadgrids" && value == "@null") ||
        (name == "pm" && (value == "greenwich" || number(value) == 0.0)) ||
        (name == "axis" && value == "enu")) {
      continue;
    }
    if (name == "datum" || name == "ellps") {
      if (value == "WGS84") {
        spec.flattening = kWgs84;
      } else if (value == "NAD83" || value == "GRS80") {
        spec.flattening = kGrs80;
      } else {
        return std::nullopt;
      }
      continue;
    }
    if (name == "units") {
      if (value == "m") {
        spec.unit = 1;
      } else if (value == "km") {
        spec.unit = 1000;
      } else if (value == "ft") {
        spec.unit = 0.3048;
      } else if (value == "us-ft") {
        spec.unit = 1200.0 / 3937;
      } else {
        return std::nullopt;
      }
      continue;
    }
    if (name == "towgs84") {
      for (const auto shift : absl::StrSplit(value, ',')) {
        if (number(shift) != 0.0) {
          return std::nullopt;
        }
      }
      continue;
    }
    const auto known = number(value);
    if (!known) {
      return std::nullopt;
    }
    if (name == "lon_0") {
      spec.longitude = *known;
    } else if (name == "lat_0") {
      spec.latitude = *known;
    } else if (name == "lat_1") {
      spec.first_parallel = *known;
    } else if (name == "lat_2") {
      second = known;
    } else if (name == "lat_ts") {
      spec.true_scale = known;
    } else if (name == "k" || name == "k_0") {
      spec.scale = *known;
    } else if (name == "x_0") {
      spec.easting = *known;
    } else if (name == "y_0") {
      spec.northing = *known;
    } else if (name == "to_meter") {
      spec.unit = *known;
    } else if (name == "zone") {
      zone = known;
    } else if (name == "a") {
      spec.radius = *known;
    } else if (name == "R") {
      spec.radius = *known;
      spec.flattening = 0;
    } else if (name == "b") {
      spec.flattening = 1 - *known / spec.radius;
    } else if (name == "rf") {
      spec.flattening = *known == 0 ? 0 : 1 / *known;
    } else if (name == "f") {
      spec.flattening = *known;
    } else {
      return std::nullopt;
    }
  }
  spec.second_parallel = second.value_or(spec.first_parallel);
  if (projection == "longlat" || projection == "latlong") {
    spec.kind = Kind::LonLat;
  } else if (projection == "merc" || projection == "webmerc") {
    spec.kind = Kind::Mercator;
    spec.flattening = projection == "webmerc" ? 0 : spec.flattening;
  } else if (projection == "tmerc" || projection == "etmerc") {
    spec.kind = Kind::TransverseMercator;
  } else if (projection == "utm") {
    if (!zone || *zone < 1 || *zone > 60 || *zone != std::floor(*zone)) {
      return std::nullopt;
    }
    auto utm = Utm(static_cast<uint32_t>(*zone), is_south, spec.flattening);
    utm.radius = spec.radius;
    utm.unit = spec.unit;
    spec = utm;
  } else if (projection == "lcc") {
    spec.kind = Kind::LambertConic;
  } else if (projection == "aea") {
    spec.kind = Kind::AlbersConic;
  } else if (projection == "laea") {
    spec.kind = Kind::LambertAzimuthal;
  } else if (projection == "stere" && std::abs(spec.latitude) == 90) {
    spec.kind = Kind::PolarStereographic;
    if (spec.true_scale && std::abs(*spec.true_scale) == 90) {
      spec.true_scale.reset();
    }
  } else if (projection == "cea") {
    spec.kind = Kind::CylindricalEqualArea;
  } else if (projection == "eqc") {
    spec.kind = Kind::Equirectangular;
  } else {
    return std::nullopt;
  }
  return spec;
}

double Projection::Isometric(double sin, double tan) const noexcept {
  return std::asinh(tan) - _e * std::atanh(_e * sin);
}

double Projection::LatitudeOfIsometric(double isometric) const noexcept {
  const auto goal = std::sinh(isometric);
  if (_e == 0 || !std::isfinite(goal)) {
    return std::atan(goal);
  }
  constexpr int kMostSteps = 5;
  constexpr double kEnough = 1e-15;
  auto tan = goal / (1 - _e2);
  for (int step = 0; step != kMostSteps; ++step) {
    const auto sec = std::sqrt(1 + tan * tan);
    const auto sin = tan / sec;
    const auto shift = std::sinh(_e * std::atanh(_e * sin));
    const auto reached = tan * std::sqrt(1 + shift * shift) - shift * sec;
    const auto change = (goal - reached) * (1 + (1 - _e2) * tan * tan) /
                        ((1 - _e2) * sec * std::sqrt(1 + reached * reached));
    tan += change;
    if (std::abs(change) <= kEnough * std::max(1.0, std::abs(tan))) {
      break;
    }
  }
  return std::atan(tan);
}

double Projection::ParallelRadius(double latitude) const noexcept {
  const auto sin = std::sin(latitude);
  return std::cos(latitude) / std::sqrt(1 - _e2 * sin * sin);
}

double Projection::Authalic(double sin) const noexcept {
  if (_e == 0) {
    return 2 * sin;
  }
  return (1 - _e2) * (sin / (1 - _e2 * sin * sin) + std::atanh(_e * sin) / _e);
}

double Projection::LatitudeOfAuthalic(double authalic) const noexcept {
  const auto sin = std::clamp(authalic / _polar, -1.0, 1.0);
  if (_e == 0 || std::abs(sin) == 1) {
    return std::asin(sin);
  }
  constexpr int kMostSteps = 10;
  constexpr double kEnough = 1e-15;
  auto latitude = std::asin(sin);
  for (int step = 0; step != kMostSteps; ++step) {
    const auto at = std::sin(latitude);
    const auto part = 1 - _e2 * at * at;
    const auto change = part * part / (2 * std::cos(latitude) * (1 - _e2)) *
                        (authalic - Authalic(at));
    latitude = std::clamp(latitude + change, -kHalfPi, kHalfPi);
    if (!(std::abs(change) > kEnough)) {
      break;
    }
  }
  return latitude;
}

void Projection::PrepareTransverse() {
  const auto n = _spec.flattening / (2 - _spec.flattening);
  const auto n2 = n * n;
  const auto n3 = n2 * n;
  const auto n4 = n2 * n2;
  const auto n5 = n4 * n;
  const auto n6 = n4 * n2;
  _forward = {
    n / 2 - 2 * n2 / 3 + 5 * n3 / 16 + 41 * n4 / 180 - 127 * n5 / 288 +
      7891 * n6 / 37800,
    13 * n2 / 48 - 3 * n3 / 5 + 557 * n4 / 1440 + 281 * n5 / 630 -
      1983433 * n6 / 1935360,
    61 * n3 / 240 - 103 * n4 / 140 + 15061 * n5 / 26880 + 167603 * n6 / 181440,
    49561 * n4 / 161280 - 179 * n5 / 168 + 6601661 * n6 / 7257600,
    34729 * n5 / 80640 - 3418889 * n6 / 1995840,
    212378941 * n6 / 319334400,
  };
  _inverse = {
    n / 2 - 2 * n2 / 3 + 37 * n3 / 96 - n4 / 360 - 81 * n5 / 512 +
      96199 * n6 / 604800,
    n2 / 48 + n3 / 15 - 437 * n4 / 1440 + 46 * n5 / 105 -
      1118711 * n6 / 3870720,
    17 * n3 / 480 - 37 * n4 / 840 - 209 * n5 / 4480 + 5569 * n6 / 90720,
    4397 * n4 / 161280 - 11 * n5 / 504 - 830251 * n6 / 7257600,
    4583 * n5 / 161280 - 108847 * n6 / 3991680,
    20648693 * n6 / 638668800,
  };
  _scale = _spec.scale / (1 + n) * (1 + n2 / 4 + n4 / 64 + n6 / 256);
  _origin = 0;
  _origin = Forward<Kind::TransverseMercator>(0, _spec.latitude * kDegree).y;
}

void Projection::PrepareConic() {
  const auto first = _spec.first_parallel * kDegree;
  const auto second = _spec.second_parallel * kDegree;
  const auto isometric = [&](double latitude) {
    return Isometric(std::sin(latitude), std::tan(latitude));
  };
  constexpr double kSameParallel = 1e-10;
  const auto radius = ParallelRadius(first);
  _cone = std::abs(first - second) < kSameParallel
            ? std::sin(first)
            : std::log(radius / ParallelRadius(second)) /
                (isometric(second) - isometric(first));
  _scale = _spec.scale * radius / _cone * std::exp(_cone * isometric(first));
  const auto origin = _spec.latitude * kDegree;
  _origin = std::abs(_spec.latitude) == 90
              ? 0
              : _scale * std::exp(-_cone * isometric(origin));
}

void Projection::PrepareAlbers() {
  const auto first = _spec.first_parallel * kDegree;
  const auto second = _spec.second_parallel * kDegree;
  const auto radius = ParallelRadius(first);
  const auto authalic = Authalic(std::sin(first));
  constexpr double kSameParallel = 1e-10;
  if (std::abs(first - second) < kSameParallel) {
    _cone = std::sin(first);
  } else {
    const auto other = ParallelRadius(second);
    _cone = (radius * radius - other * other) /
            (Authalic(std::sin(second)) - authalic);
  }
  _constant = radius * radius + _cone * authalic;
  _origin = std::sqrt(_constant -
                      _cone * Authalic(std::sin(_spec.latitude * kDegree))) /
            _cone;
}

void Projection::PrepareAzimuthal() {
  if (std::abs(_spec.latitude) == 90) {
    _side = _spec.latitude > 0 ? 1 : -1;
    return;
  }
  _side = 0;
  const auto latitude = _spec.latitude * kDegree;
  _sin_origin = Authalic(std::sin(latitude)) / _polar;
  _cos_origin = std::sqrt(1 - _sin_origin * _sin_origin);
  _scale = std::sqrt(_polar / 2);
  _stretch = ParallelRadius(latitude) / (_scale * _cos_origin);
}

void Projection::PreparePolar() {
  _side = _spec.latitude > 0 ? 1 : -1;
  if (_spec.true_scale) {
    const auto latitude = _side * *_spec.true_scale * kDegree;
    _scale = ParallelRadius(latitude) *
             std::exp(Isometric(std::sin(latitude), std::tan(latitude)));
  } else {
    _scale = 2 * _spec.scale /
             std::sqrt(std::pow(1 + _e, 1 + _e) * std::pow(1 - _e, 1 - _e));
  }
}

void Projection::PrepareEquirectangular() {
  const auto n = _spec.flattening / (2 - _spec.flattening);
  const auto n2 = n * n;
  const auto n3 = n2 * n;
  const auto n4 = n2 * n2;
  const auto n5 = n4 * n;
  const auto n6 = n4 * n2;
  _forward = {
    -3 * n / 2 + 9 * n3 / 16 - 3 * n5 / 32,
    15 * n2 / 16 - 15 * n4 / 32 + 135 * n6 / 2048,
    -35 * n3 / 48 + 105 * n5 / 256,
    315 * n4 / 512 - 189 * n6 / 512,
    -693 * n5 / 1280,
    1001 * n6 / 2048,
  };
  _inverse = {
    3 * n / 2 - 27 * n3 / 32 + 269 * n5 / 512,
    21 * n2 / 16 - 55 * n4 / 32 + 6759 * n6 / 4096,
    151 * n3 / 96 - 417 * n5 / 128,
    1097 * n4 / 512 - 15543 * n6 / 2560,
    8011 * n5 / 2560,
    293393 * n6 / 61440,
  };
  _stretch = (1 + n2 / 4 + n4 / 64 + n6 / 256) / (1 + n);
  _scale = ParallelRadius(_spec.true_scale.value_or(0) * kDegree);
  _origin = 0;
  _origin = Forward<Kind::Equirectangular>(0, _spec.latitude * kDegree).y;
}

Projection::Projection(const ProjectionSpec& spec)
  : _spec{spec},
    _e2{spec.flattening * (2 - spec.flattening)},
    _e{std::sqrt(_e2)} {
  _polar = Authalic(1);
  switch (_spec.kind) {
    case Kind::Mercator:
      _scale = _spec.true_scale ? ParallelRadius(*_spec.true_scale * kDegree)
                                : _spec.scale;
      break;
    case Kind::TransverseMercator:
      PrepareTransverse();
      break;
    case Kind::LambertConic:
      PrepareConic();
      break;
    case Kind::AlbersConic:
      PrepareAlbers();
      break;
    case Kind::LambertAzimuthal:
      PrepareAzimuthal();
      break;
    case Kind::PolarStereographic:
      PreparePolar();
      break;
    case Kind::CylindricalEqualArea:
      _scale = ParallelRadius(_spec.true_scale.value_or(0) * kDegree);
      break;
    case Kind::Equirectangular:
      PrepareEquirectangular();
      break;
    case Kind::LonLat:
      break;
  }
}

template<ProjectionSpec::Kind K>
Projection::Place Projection::Forward(double turn,
                                      double latitude) const noexcept {
  const auto sin = std::sin(latitude);
  if constexpr (K == Kind::Mercator) {
    return {_scale * turn, _scale * Isometric(sin, std::tan(latitude))};
  } else if constexpr (K == Kind::TransverseMercator) {
    const auto tan = std::sinh(Isometric(sin, std::tan(latitude)));
    const auto cos_turn = std::cos(turn);
    const auto xi = std::atan2(tan, cos_turn);
    const auto eta = std::asinh(std::sin(turn) / std::hypot(tan, cos_turn));
    auto x = eta;
    auto y = xi;
    for (size_t at = 0; at != _forward.size(); ++at) {
      const auto twice = 2 * static_cast<double>(at + 1);
      x += _forward[at] * std::cos(twice * xi) * std::sinh(twice * eta);
      y += _forward[at] * std::sin(twice * xi) * std::cosh(twice * eta);
    }
    return {_scale * x, _scale * y - _origin};
  } else if constexpr (K == Kind::LambertConic) {
    const bool at_apex =
      std::abs(latitude) == kHalfPi && (latitude > 0) == (_cone > 0);
    const auto radius =
      at_apex ? 0
              : _scale * std::exp(-_cone * Isometric(sin, std::tan(latitude)));
    return {radius * std::sin(_cone * turn),
            _origin - radius * std::cos(_cone * turn)};
  } else if constexpr (K == Kind::AlbersConic) {
    const auto radius =
      std::sqrt(std::max(_constant - _cone * Authalic(sin), 0.0)) / _cone;
    return {radius * std::sin(_cone * turn),
            _origin - radius * std::cos(_cone * turn)};
  } else if constexpr (K == Kind::LambertAzimuthal) {
    const auto authalic = Authalic(sin);
    if (_side != 0) {
      const auto radius = std::sqrt(std::max(_polar - _side * authalic, 0.0));
      return {radius * std::sin(turn), -_side * radius * std::cos(turn)};
    }
    const auto sin_beta = std::clamp(authalic / _polar, -1.0, 1.0);
    const auto cos_beta = std::sqrt(1 - sin_beta * sin_beta);
    const auto cos_turn = std::cos(turn);
    const auto spread = std::sqrt(
      2 / (1 + _sin_origin * sin_beta + _cos_origin * cos_beta * cos_turn));
    return {_scale * _stretch * spread * cos_beta * std::sin(turn),
            _scale / _stretch * spread *
              (_cos_origin * sin_beta - _sin_origin * cos_beta * cos_turn)};
  } else if constexpr (K == Kind::PolarStereographic) {
    const auto up = _side * latitude;
    const auto radius =
      up == kHalfPi ? 0
                    : _scale * std::exp(-Isometric(std::sin(up), std::tan(up)));
    return {radius * std::sin(turn), -_side * radius * std::cos(turn)};
  } else if constexpr (K == Kind::CylindricalEqualArea) {
    return {_scale * turn, Authalic(sin) / (2 * _scale)};
  } else if constexpr (K == Kind::Equirectangular) {
    auto y = latitude;
    for (size_t at = 0; at != _forward.size(); ++at) {
      y += _forward[at] * std::sin(2 * static_cast<double>(at + 1) * latitude);
    }
    return {_scale * turn, _stretch * y - _origin};
  }
}

template<ProjectionSpec::Kind K>
Projection::Place Projection::Inverse(double x, double y) const noexcept {
  if constexpr (K == Kind::Mercator) {
    return {x / _scale, LatitudeOfIsometric(y / _scale)};
  } else if constexpr (K == Kind::TransverseMercator) {
    const auto xi = (y + _origin) / _scale;
    const auto eta = x / _scale;
    auto to_xi = xi;
    auto to_eta = eta;
    for (size_t at = 0; at != _inverse.size(); ++at) {
      const auto twice = 2 * static_cast<double>(at + 1);
      to_xi -= _inverse[at] * std::sin(twice * xi) * std::cosh(twice * eta);
      to_eta -= _inverse[at] * std::cos(twice * xi) * std::sinh(twice * eta);
    }
    const auto sinh = std::sinh(to_eta);
    const auto cos = std::cos(to_xi);
    const auto tan = std::sin(to_xi) / std::hypot(sinh, cos);
    return {std::atan2(sinh, cos), LatitudeOfIsometric(std::asinh(tan))};
  } else if constexpr (K == Kind::LambertConic) {
    const auto side = _cone < 0 ? -1.0 : 1.0;
    const auto down = _origin - y;
    const auto radius = side * std::hypot(x, down);
    const auto turn = std::atan2(side * x, side * down) / _cone;
    const auto latitude =
      radius == 0 ? side * kHalfPi
                  : LatitudeOfIsometric(-std::log(radius / _scale) / _cone);
    return {turn, latitude};
  } else if constexpr (K == Kind::AlbersConic) {
    const auto side = _cone < 0 ? -1.0 : 1.0;
    const auto down = _origin - y;
    const auto radius = std::hypot(x, down) * _cone;
    return {std::atan2(side * x, side * down) / _cone,
            LatitudeOfAuthalic((_constant - radius * radius) / _cone)};
  } else if constexpr (K == Kind::LambertAzimuthal) {
    if (_side != 0) {
      const auto squared = x * x + y * y;
      return {std::atan2(x, -_side * y),
              LatitudeOfAuthalic(_side * (_polar - squared))};
    }
    const auto east = x / (_scale * _stretch);
    const auto north = y * _stretch / _scale;
    const auto radius = std::hypot(east, north);
    if (radius == 0) {
      return {0, _spec.latitude * kDegree};
    }
    const auto angle = 2 * std::asin(std::min(radius / 2, 1.0));
    const auto sin = std::sin(angle);
    const auto cos = std::cos(angle);
    return {std::atan2(east * sin,
                       radius * _cos_origin * cos - north * _sin_origin * sin),
            LatitudeOfAuthalic(_polar * (cos * _sin_origin +
                                         north * sin * _cos_origin / radius))};
  } else if constexpr (K == Kind::PolarStereographic) {
    const auto radius = std::hypot(x, y);
    const auto latitude =
      radius == 0 ? kHalfPi : LatitudeOfIsometric(-std::log(radius / _scale));
    return {radius == 0 ? 0 : std::atan2(x, -_side * y), _side * latitude};
  } else if constexpr (K == Kind::CylindricalEqualArea) {
    return {x / _scale, LatitudeOfAuthalic(2 * _scale * y)};
  } else if constexpr (K == Kind::Equirectangular) {
    const auto rectified = (y + _origin) / _stretch;
    auto latitude = rectified;
    for (size_t at = 0; at != _inverse.size(); ++at) {
      latitude +=
        _inverse[at] * std::sin(2 * static_cast<double>(at + 1) * rectified);
    }
    return {x / _scale, latitude};
  }
}

namespace {

template<typename F>
void ForKind(Kind kind, F&& f) {
  switch (kind) {
    case Kind::LonLat:
      break;
    case Kind::Mercator:
      f.template operator()<Kind::Mercator>();
      break;
    case Kind::TransverseMercator:
      f.template operator()<Kind::TransverseMercator>();
      break;
    case Kind::LambertConic:
      f.template operator()<Kind::LambertConic>();
      break;
    case Kind::AlbersConic:
      f.template operator()<Kind::AlbersConic>();
      break;
    case Kind::LambertAzimuthal:
      f.template operator()<Kind::LambertAzimuthal>();
      break;
    case Kind::PolarStereographic:
      f.template operator()<Kind::PolarStereographic>();
      break;
    case Kind::CylindricalEqualArea:
      f.template operator()<Kind::CylindricalEqualArea>();
      break;
    case Kind::Equirectangular:
      f.template operator()<Kind::Equirectangular>();
      break;
  }
}

}  // namespace

void Projection::FromLonLat(double* xs, double* ys, size_t count) const {
  const auto size = _spec.radius / _spec.unit;
  const auto easting = _spec.easting / _spec.unit;
  const auto northing = _spec.northing / _spec.unit;
  ForKind(_spec.kind, [&]<Kind K> {
    for (size_t at = 0; at != count; ++at) {
      const auto turn = Turned(xs[at] - _spec.longitude) * kDegree;
      const auto place = std::abs(ys[at]) <= 90
                           ? Forward<K>(turn, ys[at] * kDegree)
                           : Place{kNaN, kNaN};
      xs[at] = place.x * size + easting;
      ys[at] = place.y * size + northing;
    }
  });
}

void Projection::ToLonLat(double* xs, double* ys, size_t count) const {
  const auto size = _spec.radius / _spec.unit;
  const auto easting = _spec.easting / _spec.unit;
  const auto northing = _spec.northing / _spec.unit;
  ForKind(_spec.kind, [&]<Kind K> {
    for (size_t at = 0; at != count; ++at) {
      const auto [turn, latitude] =
        Inverse<K>((xs[at] - easting) / size, (ys[at] - northing) / size);
      xs[at] = Turned(turn / kDegree + _spec.longitude);
      ys[at] = latitude / kDegree;
    }
  });
}

}  // namespace irs::geo
