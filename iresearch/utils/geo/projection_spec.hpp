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

#include <array>
#include <cstdint>
#include <optional>
#include <span>

#include "iresearch/utils/geo/longitudes.hpp"

namespace irs::geo {

struct Area {
  static constexpr double kPerDegree = 100;

  Longitudes OfLongitudes() const noexcept {
    return {west / kPerDegree, east / kPerDegree};
  }

  bool Contains(double longitude, double latitude) const noexcept {
    return latitude * kPerDegree >= south && latitude * kPerDegree <= north &&
           OfLongitudes().Contains(longitude);
  }

  friend bool operator==(const Area&, const Area&) = default;

  int16_t west = -18000;
  int16_t south = -9000;
  int16_t east = 18000;
  int16_t north = 9000;
};

bool Covers(const Area& whole, const Area& part) noexcept;
double Overlap(const Area& left, const Area& right) noexcept;

struct DatumShift {
  bool IsNull() const noexcept {
    for (const auto value : values) {
      if (value != 0) {
        return false;
      }
    }
    return true;
  }

  friend bool operator==(const DatumShift&, const DatumShift&) = default;

  std::array<double, 7> values{};
  float accuracy = -1;
  float size = 0;
  Area area;
  bool is_inverse = false;
  bool is_offshore = false;
};

struct Datum {
  const DatumShift* MainShift(const Area& area) const noexcept;

  bool operator==(const Datum& other) const noexcept {
    return radius == other.radius && flattening == other.flattening &&
           meridian == other.meridian && known.data() == other.known.data() &&
           own == other.own;
  }

  double radius = 6378137;
  double flattening = 1 / 298.257223563;
  double meridian = 0;
  Area area;
  std::span<const DatumShift> known;
  std::optional<DatumShift> own = std::nullopt;
};

enum class AxisOrder : uint8_t {
  EastNorth,
  WestSouth,
  SouthWest,
  WestNorth,
  NorthWest,
  EastSouth,
  SouthEast,
};

struct ProjectionSpec {
  enum class Kind : uint8_t {
    LonLat,
    Geocentric,
    Mercator,
    TransverseMercator,
    ZonedMercator,
    ObliqueMercator,
    SwissMercator,
    LabordeMercator,
    CylindricalEqualArea,
    Equirectangular,
    Cassini,
    Gall,
    Miller,
    CompactMiller,
    Patterson,
    LambertConic,
    AlbersConic,
    EquidistantConic,
    LambertNearConformal,
    Polyconic,
    Bonne,
    Krovak,
    LambertAzimuthal,
    Stereographic,
    ObliqueStereographic,
    AzimuthalEquidistant,
    Guam,
    Orthographic,
    Gnomonic,
    Perspective,
    Geostationary,
    TwoPointEquidistant,
    ColombiaUrban,
    NewZealandGrid,
    Sinusoidal,
    EqualEarth,
    Mollweide,
    Wagner4,
    Wagner5,
    Wagner7,
    Eckert1,
    Eckert2,
    Eckert3,
    Eckert4,
    Eckert5,
    Eckert6,
    Winkel1,
    Winkel2,
    WinkelTripel,
    Aitoff,
    Hammer,
    Robinson,
    NaturalEarth,
    NaturalEarth2,
    Times,
    VanDerGrinten,
    Loximuthal,
    CrasterParabolic,
    QuarticAuthalic,
    FlatPolarQuartic,
    Goode,
    GoodeOcean,
    AdamsSquare,
    Spilhaus,
    PeirceSquare,
    PeirceDiamond,
  };

  bool operator==(const ProjectionSpec&) const = default;

  Kind kind = Kind::LonLat;
  Datum datum;
  double radius = 6378137;
  double flattening = 1 / 298.257223563;
  Area area;
  AxisOrder axes = AxisOrder::EastNorth;
  double angle_unit = 1;
  double unit = 1;
  double longitude = 0;
  double latitude = 0;
  double first_parallel = 0;
  double second_parallel = 0;
  double first_longitude = 0;
  double second_longitude = 0;
  std::optional<double> true_scale = std::nullopt;
  std::optional<double> azimuth = std::nullopt;
  std::optional<double> rectified = std::nullopt;
  double tilt = 0;
  double height = 0;
  double zone_width = 6;
  double scale = 1;
  double easting = 0;
  double northing = 0;
  bool is_variant = false;
  bool has_height = false;
  bool counts_on = false;
};

inline bool IsConic(const ProjectionSpec& spec) noexcept {
  return spec.kind == ProjectionSpec::Kind::LambertConic ||
         spec.kind == ProjectionSpec::Kind::AlbersConic ||
         spec.kind == ProjectionSpec::Kind::EquidistantConic;
}

}  // namespace irs::geo
