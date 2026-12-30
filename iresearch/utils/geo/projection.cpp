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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <utility>

#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/projections/azimuthal.hpp"
#include "iresearch/utils/geo/projections/conic.hpp"
#include "iresearch/utils/geo/projections/cylindrical.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"
#include "iresearch/utils/geo/projections/world.hpp"

namespace irs::geo {
namespace {

using Kind = ProjectionSpec::Kind;

struct Position {
  double longitude;
  double latitude;
  double height;
};

struct Point {
  double x;
  double y;
  double z;
};

Point ToEarth(const Position& at, double radius, double e2) noexcept {
  const Turn latitude{at.latitude * kRadian};
  const Turn longitude{at.longitude * kRadian};
  const auto normal = radius / std::sqrt(1 - e2 * latitude.sin * latitude.sin);
  const auto flat = (normal + at.height) * latitude.cos;
  return {flat * longitude.cos, flat * longitude.sin,
          (normal * (1 - e2) + at.height) * latitude.sin};
}

Position FromEarth(const Point& at, double radius, double e2) noexcept {
  const auto flat = std::hypot(at.x, at.y);
  if (flat == 0 && at.z == 0) {
    return {0, 0, -radius};
  }
  const auto polar = std::sqrt(1 - e2);
  const auto size = std::hypot(at.z, flat * polar);
  const auto sin = at.z / size;
  const auto cos = flat * polar / size;
  const auto up = at.z + e2 / polar * radius * sin * sin * sin;
  const auto along = flat - e2 * radius * cos * cos * cos;
  const auto slope = std::hypot(up, along);
  const auto sin_latitude = up / slope;
  const auto cos_latitude = along / slope;
  return {std::atan2(at.y, at.x) / kRadian, std::atan2(up, along) / kRadian,
          flat * cos_latitude + at.z * sin_latitude -
            radius * std::sqrt(1 - e2 * sin_latitude * sin_latitude)};
}

Point Shifted(const Point& at, const DatumShift& shift,
              bool is_backwards) noexcept {
  constexpr double kSecond = kRadian / 3600;
  const auto [tx, ty, tz, turn_x, turn_y, turn_z, ppm] = shift.values;
  const auto rx = turn_x * kSecond;
  const auto ry = turn_y * kSecond;
  const auto rz = turn_z * kSecond;
  const auto size = 1 + ppm * 1e-6;
  if (is_backwards != shift.is_inverse) {
    const auto x = (at.x - tx) / size;
    const auto y = (at.y - ty) / size;
    const auto z = (at.z - tz) / size;
    const Point turned{x + rz * y - ry * z, y - rz * x + rx * z,
                       z + ry * x - rx * y};
    const auto squared = rx * rx + ry * ry + rz * rz;
    constexpr double kLarge = 1e-7;
    if (squared < kLarge) {
      return turned;
    }
    const auto along = rx * x + ry * y + rz * z;
    return {(turned.x + along * rx) / (1 + squared),
            (turned.y + along * ry) / (1 + squared),
            (turned.z + along * rz) / (1 + squared)};
  }
  return {tx + size * (at.x - rz * at.y + ry * at.z),
          ty + size * (rz * at.x + at.y - rx * at.z),
          tz + size * (-ry * at.x + rx * at.y + at.z)};
}

void Arrange(AxisOrder order, double* xs, double* ys, size_t count) noexcept {
  const auto each = [&](auto&& change) {
    for (size_t at = 0; at != count; ++at) {
      change(xs[at], ys[at]);
    }
  };
  switch (order) {
    case AxisOrder::EastNorth:
      break;
    case AxisOrder::WestSouth:
      each([](double& x, double& y) {
        x = -x;
        y = -y;
      });
      break;
    case AxisOrder::SouthWest:
      each([](double& x, double& y) { x = -std::exchange(y, -x); });
      break;
    case AxisOrder::WestNorth:
      each([](double& x, double&) { x = -x; });
      break;
    case AxisOrder::EastSouth:
      each([](double&, double& y) { y = -y; });
      break;
    case AxisOrder::NorthWest:
      each([](double& x, double& y) { x = std::exchange(y, -x); });
      break;
    case AxisOrder::SouthEast:
      each([](double& x, double& y) { x = -std::exchange(y, x); });
      break;
  }
}

const Area& SmallerOf(const Area& left, const Area& right) noexcept {
  return Overlap(left, left) < Overlap(right, right) ? left : right;
}

const Area& UsedArea(const Area& area, const Datum& datum) noexcept {
  return area == Area{} ? datum.area : area;
}

Area ServedArea(const ProjectionSpec& spec) noexcept {
  return spec.kind == ProjectionSpec::Kind::LonLat
           ? Area{}
           : UsedArea(spec.area, spec.datum);
}

AxisOrder Back(AxisOrder order) noexcept {
  switch (order) {
    case AxisOrder::NorthWest:
      return AxisOrder::SouthEast;
    case AxisOrder::SouthEast:
      return AxisOrder::NorthWest;
    default:
      return order;
  }
}

class LonLat final : public Projection {
 public:
  explicit LonLat(const ProjectionSpec& spec) noexcept
    : _meridian{spec.datum.meridian}, _unit{spec.angle_unit} {}

  void FromLonLat(double* xs, double* ys, double*,
                  size_t count) const noexcept final {
    if (_meridian == 0 && _unit == 1) {
      return;
    }
    const auto meridian = _meridian;
    const auto unit = _unit;
    for (size_t at = 0; at != count; ++at) {
      xs[at] = Wrapped(xs[at] - meridian) / unit;
      ys[at] /= unit;
    }
  }

  void ToLonLat(double* xs, double* ys, double*,
                size_t count) const noexcept final {
    if (_meridian == 0 && _unit == 1) {
      return;
    }
    const auto meridian = _meridian;
    const auto unit = _unit;
    for (size_t at = 0; at != count; ++at) {
      xs[at] = Wrapped(xs[at] * unit + meridian);
      ys[at] *= unit;
    }
  }

 private:
  double _meridian;
  double _unit;
};

class Geocentric final : public Projection {
 public:
  explicit Geocentric(const ProjectionSpec& spec) noexcept
    : _radius{spec.datum.radius / spec.unit},
      _unit{spec.unit},
      _e2{spec.datum.flattening * (2 - spec.datum.flattening)} {}

  void FromLonLat(double* xs, double* ys, double* zs,
                  size_t count) const noexcept final {
    for (size_t at = 0; at != count; ++at) {
      const auto point =
        ToEarth({xs[at], ys[at], zs ? zs[at] / _unit : 0}, _radius, _e2);
      xs[at] = point.x;
      ys[at] = point.y;
      if (zs) {
        zs[at] = point.z;
      }
    }
  }

  void ToLonLat(double* xs, double* ys, double* zs,
                size_t count) const noexcept final {
    for (size_t at = 0; at != count; ++at) {
      const auto position =
        FromEarth({xs[at], ys[at], zs ? zs[at] : 0}, _radius, _e2);
      xs[at] = position.longitude;
      ys[at] = position.latitude;
      if (zs) {
        zs[at] = position.height * _unit;
      }
    }
  }

 private:
  double _radius;
  double _unit;
  double _e2;
};

template<typename Formula>
class Flat final : public Projection {
 public:
  explicit Flat(const ProjectionSpec& spec) noexcept
    : _formula{spec},
      _centre{spec.longitude + spec.datum.meridian},
      _size{spec.radius / spec.unit},
      _easting{spec.easting / spec.unit},
      _northing{spec.northing / spec.unit},
      _axes{spec.axes} {}

  void FromLonLat(double* xs, double* ys, double*,
                  size_t count) const noexcept final {
    const auto formula = _formula;
    const auto centre = _centre;
    const auto radius = _size;
    const auto easting = _easting;
    const auto northing = _northing;
    for (size_t at = 0; at != count; ++at) {
      const bool is_on_globe = std::abs(ys[at]) <= 90;
      const auto latitude = is_on_globe ? ys[at] : 0;
      const auto size = is_on_globe ? radius : kNoPlace;
      const auto [x, y] =
        formula.Forward(Wrapped(xs[at] - centre) * kRadian, latitude * kRadian);
      xs[at] = x * size + easting;
      ys[at] = y * size + northing;
    }
    Arrange(_axes, xs, ys, count);
  }

  void ToLonLat(double* xs, double* ys, double*,
                size_t count) const noexcept final {
    Arrange(Back(_axes), xs, ys, count);
    const auto formula = _formula;
    const auto centre = _centre;
    const auto size = _size;
    const auto easting = _easting;
    const auto northing = _northing;
    for (size_t at = 0; at != count; ++at) {
      const auto [turn, latitude] =
        formula.Inverse((xs[at] - easting) / size, (ys[at] - northing) / size);
      xs[at] = Wrapped(turn / kRadian + centre);
      ys[at] = latitude / kRadian;
    }
  }

 private:
  Formula _formula;
  double _centre;
  double _size;
  double _easting;
  double _northing;
  AxisOrder _axes;
};

}  // namespace

std::shared_ptr<const Projection> Projection::Make(const ProjectionSpec& spec) {
  switch (spec.kind) {
    case Kind::LonLat:
      return std::make_shared<LonLat>(spec);
    case Kind::Geocentric:
      return std::make_shared<Geocentric>(spec);
    case Kind::Mercator:
      return std::make_shared<Flat<Mercator>>(spec);
    case Kind::TransverseMercator:
      return std::make_shared<Flat<TransverseMercator>>(spec);
    case Kind::ZonedMercator:
      return std::make_shared<Flat<ZonedMercator>>(spec);
    case Kind::ObliqueMercator:
      return std::make_shared<Flat<ObliqueMercator>>(spec);
    case Kind::SwissMercator:
      return std::make_shared<Flat<SwissMercator>>(spec);
    case Kind::LabordeMercator:
      return std::make_shared<Flat<LabordeMercator>>(spec);
    case Kind::CylindricalEqualArea:
      return std::make_shared<Flat<CylindricalEqualArea>>(spec);
    case Kind::Equirectangular:
      return std::make_shared<Flat<Equirectangular>>(spec);
    case Kind::Cassini:
      return std::make_shared<Flat<Cassini>>(spec);
    case Kind::Gall:
      return std::make_shared<Flat<Gall>>(spec);
    case Kind::Miller:
      return std::make_shared<Flat<Miller>>(spec);
    case Kind::CompactMiller:
      return std::make_shared<Flat<CompactMiller>>(spec);
    case Kind::Patterson:
      return std::make_shared<Flat<Patterson>>(spec);
    case Kind::LambertConic:
      return std::make_shared<Flat<LambertConic>>(spec);
    case Kind::AlbersConic:
      return std::make_shared<Flat<AlbersConic>>(spec);
    case Kind::EquidistantConic:
      return std::make_shared<Flat<EquidistantConic>>(spec);
    case Kind::LambertNearConformal:
      return std::make_shared<Flat<LambertNearConformal>>(spec);
    case Kind::Polyconic:
      return std::make_shared<Flat<Polyconic>>(spec);
    case Kind::Bonne:
      return std::make_shared<Flat<Bonne>>(spec);
    case Kind::Krovak:
      return std::make_shared<Flat<Krovak>>(spec);
    case Kind::LambertAzimuthal:
      return std::make_shared<Flat<LambertAzimuthal>>(spec);
    case Kind::Stereographic:
      return std::make_shared<Flat<Stereographic>>(spec);
    case Kind::ObliqueStereographic:
      return std::make_shared<Flat<ObliqueStereographic>>(spec);
    case Kind::AzimuthalEquidistant:
      return std::make_shared<Flat<AzimuthalEquidistant>>(spec);
    case Kind::Guam:
      return std::make_shared<Flat<Guam>>(spec);
    case Kind::Orthographic:
      return std::make_shared<Flat<Orthographic>>(spec);
    case Kind::Gnomonic:
      return std::make_shared<Flat<Gnomonic>>(spec);
    case Kind::Perspective:
      return std::make_shared<Flat<Perspective>>(spec);
    case Kind::Geostationary:
      return std::make_shared<Flat<Geostationary>>(spec);
    case Kind::TwoPointEquidistant:
      return std::make_shared<Flat<TwoPointEquidistant>>(spec);
    case Kind::ColombiaUrban:
      return std::make_shared<Flat<ColombiaUrban>>(spec);
    case Kind::NewZealandGrid:
      return std::make_shared<Flat<NewZealandGrid>>(spec);
    case Kind::Sinusoidal:
      return std::make_shared<Flat<Sinusoidal>>(spec);
    case Kind::EqualEarth:
      return std::make_shared<Flat<EqualEarth>>(spec);
    case Kind::Mollweide:
      return std::make_shared<Flat<Mollweide>>(spec);
    case Kind::Wagner4:
      return std::make_shared<Flat<Wagner4>>(spec);
    case Kind::Wagner5:
      return std::make_shared<Flat<Wagner5>>(spec);
    case Kind::Wagner7:
      return std::make_shared<Flat<Wagner7>>(spec);
    case Kind::Eckert1:
      return std::make_shared<Flat<Eckert1>>(spec);
    case Kind::Eckert2:
      return std::make_shared<Flat<Eckert2>>(spec);
    case Kind::Eckert3:
      return std::make_shared<Flat<Eckert3>>(spec);
    case Kind::Eckert4:
      return std::make_shared<Flat<Eckert4>>(spec);
    case Kind::Eckert5:
      return std::make_shared<Flat<Eckert5>>(spec);
    case Kind::Eckert6:
      return std::make_shared<Flat<Eckert6>>(spec);
    case Kind::Winkel1:
      return std::make_shared<Flat<Winkel1>>(spec);
    case Kind::Winkel2:
      return std::make_shared<Flat<Winkel2>>(spec);
    case Kind::WinkelTripel:
      return std::make_shared<Flat<WinkelTripel>>(spec);
    case Kind::Aitoff:
      return std::make_shared<Flat<Aitoff>>(spec);
    case Kind::Hammer:
      return std::make_shared<Flat<Hammer>>(spec);
    case Kind::Robinson:
      return std::make_shared<Flat<Robinson>>(spec);
    case Kind::NaturalEarth:
      return std::make_shared<Flat<NaturalEarth>>(spec);
    case Kind::NaturalEarth2:
      return std::make_shared<Flat<NaturalEarth2>>(spec);
    case Kind::Times:
      return std::make_shared<Flat<Times>>(spec);
    case Kind::VanDerGrinten:
      return std::make_shared<Flat<VanDerGrinten>>(spec);
    case Kind::Loximuthal:
      return std::make_shared<Flat<Loximuthal>>(spec);
    case Kind::CrasterParabolic:
      return std::make_shared<Flat<CrasterParabolic>>(spec);
    case Kind::QuarticAuthalic:
      return std::make_shared<Flat<QuarticAuthalic>>(spec);
    case Kind::FlatPolarQuartic:
      return std::make_shared<Flat<FlatPolarQuartic>>(spec);
    case Kind::Goode:
      return std::make_shared<Flat<Goode>>(spec);
    case Kind::GoodeOcean:
      return std::make_shared<Flat<GoodeOcean>>(spec);
    case Kind::AdamsSquare:
      return std::make_shared<Flat<AdamsSquare>>(spec);
    case Kind::Spilhaus:
      return std::make_shared<Flat<Spilhaus>>(spec);
    case Kind::PeirceSquare:
      return std::make_shared<Flat<PeirceSquare>>(spec);
    case Kind::PeirceDiamond:
      return std::make_shared<Flat<PeirceDiamond>>(spec);
  }
}

bool Covers(const Area& whole, const Area& part) noexcept {
  constexpr int kAround = 36000;
  const auto width = [](const Area& area) {
    return area.east - area.west + (area.west > area.east ? kAround : 0);
  };
  const auto start = (part.west - whole.west + kAround) % kAround;
  return whole.south <= part.south && whole.north >= part.north &&
         (width(whole) == kAround || start + width(part) <= width(whole));
}

double Overlap(const Area& left, const Area& right) noexcept {
  const auto between = [](double first, double last, double from, double to) {
    return std::max(0.0, std::min(last, to) - std::max(first, from));
  };
  constexpr double kAround = 36000;
  const auto south = std::max(left.south, right.south);
  const auto north = std::min(left.north, right.north);
  if (south >= north) {
    return 0;
  }
  const auto left_east = left.east + (left.west > left.east ? kAround : 0);
  const auto right_east = right.east + (right.west > right.east ? kAround : 0);
  double width = 0;
  for (const auto turn : {-kAround, 0.0, kAround}) {
    width +=
      between(left.west, left_east, right.west + turn, right_east + turn);
  }
  constexpr double kUnit = kRadian / 100;
  return width * kUnit * (std::sin(north * kUnit) - std::sin(south * kUnit));
}

const DatumShift* Datum::MainShift(const Area& area) const noexcept {
  const DatumShift* best = nullptr;
  double most = 0;
  for (const auto& shift : known) {
    if (const auto overlap = Overlap(shift.area, area); overlap > most) {
      best = &shift;
      most = overlap;
    }
  }
  return best;
}

Reprojection::Side::Side(const Datum& datum, const Area& used)
  : radius{datum.radius}, e2{datum.flattening * (2 - datum.flattening)} {
  if (datum.own) {
    shifts.push_back(*datum.own);
    return;
  }
  struct Candidate {
    const DatumShift* shift;
    double overlap;
  };
  const auto& area = UsedArea(used, datum);
  std::vector<Candidate> candidates;
  candidates.reserve(datum.known.size());
  for (const auto& shift : datum.known) {
    if (const auto overlap = Overlap(shift.area, area); overlap > 0) {
      candidates.push_back({&shift, overlap});
    }
  }
  absl::c_stable_sort(candidates,
                      [](const Candidate& left, const Candidate& right) {
                        const bool left_known = left.shift->accuracy >= 0;
                        const bool right_known = right.shift->accuracy >= 0;
                        if (left_known != right_known) {
                          return left_known;
                        }
                        return left.overlap > right.overlap;
                      });
  shifts.reserve(candidates.size());
  for (const auto& candidate : candidates) {
    shifts.push_back(*candidate.shift);
    holds_everywhere |= Covers(candidate.shift->area, area);
  }
}

const DatumShift* Reprojection::Side::ShiftAt(double longitude, double latitude,
                                              bool is_served) const noexcept {
  const DatumShift* best = nullptr;
  for (const auto& shift : shifts) {
    if (!shift.area.Contains(longitude, latitude)) {
      continue;
    }
    const bool is_better =
      !best ||
      (!shift.is_offshore &&
       ((shift.accuracy >= 0 && shift.accuracy < best->accuracy) ||
        (shift.accuracy == best->accuracy && shift.size < best->size)));
    if (is_better) {
      best = &shift;
    }
  }
  return best || (is_served && !holds_everywhere) || shifts.empty()
           ? best
           : &shifts.front();
}

Reprojection::Reprojection(const ProjectionSpec& from, const ProjectionSpec& to)
  : _from{Projection::Make(from)},
    _to{Projection::Make(to)},
    _from_area{ServedArea(from)},
    _to_area{ServedArea(to)},
    _before{from.datum, SmallerOf(from.area, to.area)},
    _after{to.datum, SmallerOf(from.area, to.area)},
    _changes_datum{(!_before.shifts.empty() || !_after.shifts.empty()) &&
                   _before.shifts != _after.shifts},
    _changes_height{from.has_height && to.has_height} {}

void Reprojection::ChangeDatum(double* xs, double* ys, double* zs,
                               size_t count) const noexcept {
  constexpr double kRadius = 6378137;
  constexpr double kFlattening = 1 / 298.257223563;
  constexpr double kE2 = kFlattening * (2 - kFlattening);
  const auto is_same = [](const Side& side, const DatumShift& shift) {
    constexpr double kCloseRadius = 1;
    constexpr double kCloseE2 = 1e-10;
    return std::abs(side.radius - kRadius) < kCloseRadius &&
           std::abs(side.e2 - kE2) < kCloseE2 && shift.IsNull();
  };
  for (size_t at = 0; at != count; ++at) {
    const auto height = zs && std::isfinite(zs[at]) ? zs[at] : 0;
    Position position{xs[at], ys[at], height};
    const bool is_served =
      _from_area.Contains(xs[at], ys[at]) && _to_area.Contains(xs[at], ys[at]);
    if (const auto* shift = _before.ShiftAt(xs[at], ys[at], is_served);
        shift && !is_same(_before, *shift)) {
      position = FromEarth(
        Shifted(ToEarth(position, _before.radius, _before.e2), *shift, false),
        kRadius, kE2);
      if (!_changes_height) {
        position.height = height;
      }
    }
    if (const auto* shift =
          _after.ShiftAt(position.longitude, position.latitude, is_served);
        shift && !is_same(_after, *shift)) {
      position =
        FromEarth(Shifted(ToEarth(position, kRadius, kE2), *shift, true),
                  _after.radius, _after.e2);
    }
    xs[at] = position.longitude;
    ys[at] = position.latitude;
    if (zs && _changes_height) {
      zs[at] = position.height;
    }
  }
}

void Reprojection::Apply(double* xs, double* ys, double* zs,
                         size_t count) const noexcept {
  _from->ToLonLat(xs, ys, zs, count);
  if (_changes_datum) {
    ChangeDatum(xs, ys, zs, count);
  }
  _to->FromLonLat(xs, ys, zs, count);
}

}  // namespace irs::geo
