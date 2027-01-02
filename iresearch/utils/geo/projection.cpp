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
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/projections/azimuthal.hpp"
#include "iresearch/utils/geo/projections/conic.hpp"
#include "iresearch/utils/geo/projections/cylindrical.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"
#include "iresearch/utils/geo/projections/oblique.hpp"
#include "iresearch/utils/geo/projections/world.hpp"
#include "iresearch/utils/geo/space_box.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::geo {
namespace {

using Kind = ProjectionSpec::Kind;

struct Position {
  double longitude;
  double latitude;
  double height;
};

struct Ellipsoid {
  double radius;
  double e2;
};

IRS_FORCE_INLINE inline SpacePoint ToEarth(
  const Position& at, const Ellipsoid& ellipsoid) noexcept {
  const auto [radius, e2] = ellipsoid;
  const Turn latitude{at.latitude * kRadian};
  const Turn longitude{at.longitude * kRadian};
  const auto normal = radius / std::sqrt(1 - e2 * latitude.sin * latitude.sin);
  const auto flat = (normal + at.height) * latitude.cos;
  return {flat * longitude.cos, flat * longitude.sin,
          (normal * (1 - e2) + at.height) * latitude.sin};
}

IRS_FORCE_INLINE inline Position FromEarth(
  const SpacePoint& at, const Ellipsoid& ellipsoid) noexcept {
  constexpr double kLeast = std::numeric_limits<double>::min();
  const auto [radius, e2] = ellipsoid;
  const auto flat = std::sqrt(at.x * at.x + at.y * at.y);
  const auto polar = std::sqrt(1 - e2);
  const auto size =
    std::max(std::sqrt(at.z * at.z + flat * polar * flat * polar), kLeast);
  const auto sin = at.z / size;
  const auto cos = flat * polar / size;
  const auto up = at.z + e2 / polar * radius * sin * sin * sin;
  const auto along = flat - e2 * radius * cos * cos * cos;
  const bool is_deep = along <= 0;
  const auto pole = at.z < 0 ? -1.0 : 1.0;
  const auto slope = std::sqrt(up * up + along * along);
  const Turn latitude{is_deep ? pole : up / slope, is_deep ? 0 : along / slope};
  return {Arctangent(at.y, at.x) / kRadian,
          Arctangent(latitude.sin, latitude.cos) / kRadian,
          flat * latitude.cos + at.z * latitude.sin -
            radius * std::sqrt(1 - e2 * latitude.sin * latitude.sin)};
}

struct Bounds {
  Bounds(const double* xs, const double* ys, size_t count) noexcept {
    for (size_t at = 0; at != count; ++at) {
      const auto longitude = Wrapped(xs[at]);
      longitudes.west = std::min(longitudes.west, longitude);
      longitudes.east = std::max(longitudes.east, longitude);
      south = std::min(south, ys[at]);
      north = std::max(north, ys[at]);
    }
  }

  std::optional<bool> IsIn(const Area& area) const noexcept {
    const auto lowest = area.south / Area::kPerDegree;
    const auto highest = area.north / Area::kPerDegree;
    const auto across = area.OfLongitudes();
    if (!(south <= highest && north >= lowest && across.Overlaps(longitudes))) {
      return false;
    }
    return south >= lowest && north <= highest && across.Covers(longitudes)
             ? std::optional{true}
             : std::nullopt;
  }

  Longitudes longitudes{kEastmost, kWestmost};
  double south = kPole;
  double north = -kPole;
};

class Shifting {
 public:
  Shifting(const DatumShift& shift, bool is_backwards) noexcept
    : _is_backwards{is_backwards != shift.is_inverse} {
    constexpr double kSecond = kRadian / 3600;
    const auto [x, y, z, turn_x, turn_y, turn_z, ppm] = shift.values;
    _by = {x, y, z};
    _turn = {turn_x * kSecond, turn_y * kSecond, turn_z * kSecond};
    _size = 1 + ppm * 1e-6;
    constexpr double kSmall = 2e-9;
    _second_order = _turn.Dot(_turn) < kSmall ? 0 : 1;
  }

  template<bool IsBackwards>
  IRS_FORCE_INLINE SpacePoint Move(const SpacePoint& at) const noexcept {
    if constexpr (IsBackwards) {
      const SpacePoint from{(at.x - _by.x) / _size, (at.y - _by.y) / _size,
                            (at.z - _by.z) / _size};
      const auto along = _second_order * _turn.Dot(from);
      const auto per = 1 / (1 + _second_order * _turn.Dot(_turn));
      return {
        (from.x + _turn.z * from.y - _turn.y * from.z + along * _turn.x) * per,
        (from.y - _turn.z * from.x + _turn.x * from.z + along * _turn.y) * per,
        (from.z + _turn.y * from.x - _turn.x * from.y + along * _turn.z) * per};
    }
    return {_by.x + _size * (at.x - _turn.z * at.y + _turn.y * at.z),
            _by.y + _size * (_turn.z * at.x + at.y - _turn.x * at.z),
            _by.z + _size * (-_turn.y * at.x + _turn.x * at.y + at.z)};
  }

  bool IsBackwards() const noexcept { return _is_backwards; }

 private:
  SpacePoint _by;
  SpacePoint _turn;
  double _size;
  double _second_order;
  bool _is_backwards;
};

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
    : _ellipsoid{spec.datum.radius / spec.unit,
                 spec.datum.flattening * (2 - spec.datum.flattening)},
      _unit{spec.unit} {}

  void FromLonLat(double* xs, double* ys, double* zs,
                  size_t count) const noexcept final {
    Resolve(zs != nullptr, [&]<bool HasHeights> {
      const auto ellipsoid = _ellipsoid;
      const auto unit = _unit;
      for (size_t at = 0; at != count; ++at) {
        const auto height = HasHeights ? zs[at] / unit : 0;
        const auto place = ToEarth({xs[at], ys[at], height}, ellipsoid);
        xs[at] = place.x;
        ys[at] = place.y;
        if constexpr (HasHeights) {
          zs[at] = place.z;
        }
      }
    });
  }

  void ToLonLat(double* xs, double* ys, double* zs,
                size_t count) const noexcept final {
    Resolve(zs != nullptr, [&]<bool HasHeights> {
      const auto ellipsoid = _ellipsoid;
      const auto unit = _unit;
      for (size_t at = 0; at != count; ++at) {
        const auto position =
          FromEarth({xs[at], ys[at], HasHeights ? zs[at] : 0}, ellipsoid);
        xs[at] = position.longitude;
        ys[at] = position.latitude;
        if constexpr (HasHeights) {
          zs[at] = position.height * unit;
        }
      }
    });
  }

 private:
  Ellipsoid _ellipsoid;
  double _unit;
};

template<typename Formula>
class Flat final : public Projection {
 public:
  static constexpr bool kIsEndless = requires { Formula::kIsEndless; };

  explicit Flat(const ProjectionSpec& spec) noexcept
    : _formula{spec},
      _centre{spec.longitude + spec.datum.meridian},
      _size{spec.radius / spec.unit},
      _easting{spec.easting / spec.unit},
      _northing{spec.northing / spec.unit},
      _axes{spec.axes},
      _counts_on{spec.counts_on} {}

  void FromLonLat(double* xs, double* ys, double*,
                  size_t count) const noexcept final {
    const auto formula = _formula;
    const auto centre = _centre;
    const auto radius = _size;
    const auto easting = _easting;
    const auto northing = _northing;
    const bool counts_on = _counts_on;
    for (size_t at = 0; at != count; ++at) {
      const bool is_on_globe = std::abs(ys[at]) <= kPole;
      const auto latitude = is_on_globe ? ys[at] : 0;
      const auto size = is_on_globe ? radius : kNoPlace;
      const auto degrees = xs[at] - centre;
      const auto turn = counts_on ? degrees : Wrapped(degrees);
      const auto [x, y] = formula.Forward(turn * kRadian, latitude * kRadian);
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
    const bool counts_on = _counts_on;
    constexpr double kMostTurn =
      kIsEndless ? std::numeric_limits<double>::infinity() : kEastmost;
    constexpr double kSlack = 1e-7;
    for (size_t at = 0; at != count; ++at) {
      const auto place =
        formula.Inverse((xs[at] - easting) / size, (ys[at] - northing) / size);
      const auto turn = place.x / kRadian;
      const auto latitude = place.y / kRadian;
      const bool is_there = std::abs(turn) <= kMostTurn + kSlack &&
                            std::abs(latitude) <= kPole + kSlack;
      const auto degrees =
        (is_there ? Limited(turn, kMostTurn) : kNoPlace) + centre;
      xs[at] = counts_on ? degrees : Wrapped(degrees);
      ys[at] = Limited(latitude, kPole);
    }
  }

 private:
  Formula _formula;
  double _centre;
  double _size;
  double _easting;
  double _northing;
  AxisOrder _axes;
  bool _counts_on;
};

using Formulas = TypeAxis<
  TypeEntry<Kind::Mercator, Mercator>,
  TypeEntry<Kind::TransverseMercator, TransverseMercator>,
  TypeEntry<Kind::ZonedMercator, ZonedMercator>,
  TypeEntry<Kind::ObliqueMercator, ObliqueMercator>,
  TypeEntry<Kind::SwissMercator, SwissMercator>,
  TypeEntry<Kind::LabordeMercator, LabordeMercator>,
  TypeEntry<Kind::CylindricalEqualArea, CylindricalEqualArea>,
  TypeEntry<Kind::Equirectangular, Equirectangular>,
  TypeEntry<Kind::Cassini, Cassini>, TypeEntry<Kind::Gall, Gall>,
  TypeEntry<Kind::Miller, Miller>,
  TypeEntry<Kind::CompactMiller, CompactMiller>,
  TypeEntry<Kind::Patterson, Patterson>,
  TypeEntry<Kind::LambertConic, LambertConic>,
  TypeEntry<Kind::AlbersConic, AlbersConic>,
  TypeEntry<Kind::EquidistantConic, EquidistantConic>,
  TypeEntry<Kind::LambertNearConformal, LambertNearConformal>,
  TypeEntry<Kind::Polyconic, Polyconic>, TypeEntry<Kind::Bonne, Bonne>,
  TypeEntry<Kind::Krovak, KrovakCone<false>>,
  TypeEntry<Kind::LambertAzimuthal, LambertAzimuthal>,
  TypeEntry<Kind::Stereographic, Stereographic>,
  TypeEntry<Kind::ObliqueStereographic, ObliqueStereographic>,
  TypeEntry<Kind::AzimuthalEquidistant, AzimuthalEquidistant>,
  TypeEntry<Kind::Guam, Guam>, TypeEntry<Kind::Orthographic, Orthographic>,
  TypeEntry<Kind::Gnomonic, Gnomonic>,
  TypeEntry<Kind::Perspective, Perspective>,
  TypeEntry<Kind::Geostationary, Geostationary>,
  TypeEntry<Kind::TwoPointEquidistant, TwoPointEquidistant>,
  TypeEntry<Kind::ColombiaUrban, ColombiaUrban>,
  TypeEntry<Kind::NewZealandGrid, NewZealandGrid>,
  TypeEntry<Kind::Sinusoidal, Sinusoidal>,
  TypeEntry<Kind::EqualEarth, EqualEarth>,
  TypeEntry<Kind::Mollweide, Mollweide>, TypeEntry<Kind::Wagner4, Wagner4>,
  TypeEntry<Kind::Wagner5, Wagner5>, TypeEntry<Kind::Wagner7, Wagner7>,
  TypeEntry<Kind::Eckert1, Eckert1>, TypeEntry<Kind::Eckert2, Eckert2>,
  TypeEntry<Kind::Eckert3, Eckert3>, TypeEntry<Kind::Eckert4, Eckert4>,
  TypeEntry<Kind::Eckert5, Eckert5>, TypeEntry<Kind::Eckert6, Eckert6>,
  TypeEntry<Kind::Winkel1, Winkel1>, TypeEntry<Kind::Winkel2, Winkel2>,
  TypeEntry<Kind::WinkelTripel, WinkelTripel>, TypeEntry<Kind::Aitoff, Aitoff>,
  TypeEntry<Kind::Hammer, Hammer>, TypeEntry<Kind::Robinson, Robinson>,
  TypeEntry<Kind::NaturalEarth, NaturalEarth>,
  TypeEntry<Kind::NaturalEarth2, NaturalEarth2>, TypeEntry<Kind::Times, Times>,
  TypeEntry<Kind::VanDerGrinten, VanDerGrinten>,
  TypeEntry<Kind::Loximuthal, Loximuthal>,
  TypeEntry<Kind::CrasterParabolic, CrasterParabolic>,
  TypeEntry<Kind::QuarticAuthalic, QuarticAuthalic>,
  TypeEntry<Kind::FlatPolarQuartic, FlatPolarQuartic>,
  TypeEntry<Kind::Goode, Goode>, TypeEntry<Kind::GoodeOcean, GoodeOcean>,
  TypeEntry<Kind::AdamsSquare, AdamsSquare>,
  TypeEntry<Kind::Spilhaus, Spilhaus>,
  TypeEntry<Kind::PeirceSquare, PeirceSquare>,
  TypeEntry<Kind::PeirceDiamond, PeirceDiamond>>;

template<typename Formula>
std::shared_ptr<const Projection> MakeFlat(const ProjectionSpec& spec) {
  if constexpr (requires { typename Formula::Polar; }) {
    if (SideOfPole(spec.latitude) != 0) {
      return std::make_shared<Flat<typename Formula::Polar>>(spec);
    }
  }
  if constexpr (requires { typename Formula::Variant; }) {
    if (spec.is_variant) {
      return std::make_shared<Flat<typename Formula::Variant>>(spec);
    }
  }
  return std::make_shared<Flat<Formula>>(spec);
}

constexpr Ellipsoid kHub{.radius = 6378137,
                         .e2 = (2 - 1 / 298.257223563) / 298.257223563};

bool IsHub(const Ellipsoid& ellipsoid) noexcept {
  constexpr double kCloseRadius = 1;
  constexpr double kCloseE2 = 1e-10;
  return std::abs(ellipsoid.radius - kHub.radius) < kCloseRadius &&
         std::abs(ellipsoid.e2 - kHub.e2) < kCloseE2;
}

}  // namespace

struct Reprojection::Corners {
  static constexpr size_t kMost = 128;

  double* xs;
  double* ys;
  size_t count;
  std::array<double, kMost> heights;
  std::array<bool, kMost> are_served;
  bool is_same_served;
};

std::shared_ptr<const Projection> Projection::Make(const ProjectionSpec& spec) {
  if (spec.kind == Kind::LonLat) {
    return std::make_shared<LonLat>(spec);
  }
  if (spec.kind == Kind::Geocentric) {
    return std::make_shared<Geocentric>(spec);
  }
  return Resolve<Formulas>(
    spec.kind, [&]<typename Formula> { return MakeFlat<Formula>(spec); });
}

bool Covers(const Area& whole, const Area& part) noexcept {
  const auto longitudes = part.OfLongitudes();
  return whole.south <= part.south && whole.north >= part.north &&
         whole.OfLongitudes().SharedWidth(longitudes) >=
           longitudes.Width() - kLongitudeSlack;
}

double Overlap(const Area& left, const Area& right) noexcept {
  const auto south = std::max(left.south, right.south);
  const auto north = std::min(left.north, right.north);
  if (south >= north) {
    return 0;
  }
  const auto up = [](int16_t latitude) {
    return Turn::OfDegrees(latitude / Area::kPerDegree).sin;
  };
  const auto width = left.OfLongitudes().SharedWidth(right.OfLongitudes());
  return std::rint(width * Area::kPerDegree) * (up(north) - up(south));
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

Reprojection::Side::Side(const Datum& datum, const Area& used,
                         bool is_backwards)
  : radius{datum.radius},
    e2{datum.flattening * (2 - datum.flattening)},
    is_backwards{is_backwards} {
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

template<typename Contains>
const DatumShift* Reprojection::Side::ShiftOf(Contains&& contains,
                                              bool is_served) const noexcept {
  const DatumShift* best = nullptr;
  for (const auto& shift : shifts) {
    if (!contains(shift.area)) {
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

void Reprojection::Side::Move(Corners& corners, size_t begin, size_t count,
                              const DatumShift* shift,
                              bool moves_heights) const noexcept {
  const Ellipsoid own{radius, e2};
  if (!shift || (IsHub(own) && shift->IsNull())) {
    return;
  }
  const Shifting shifting{*shift, is_backwards};
  Resolve(shifting.IsBackwards(), [&]<bool IsBackwards> {
    const auto by = shifting;
    const auto from = is_backwards ? kHub : own;
    const auto to = is_backwards ? own : kHub;
    auto* const xs = corners.xs;
    auto* const ys = corners.ys;
    for (size_t at = begin; at != begin + count; ++at) {
      const auto position =
        FromEarth(by.Move<IsBackwards>(
                    ToEarth({xs[at], ys[at], corners.heights[at]}, from)),
                  to);
      xs[at] = position.longitude;
      ys[at] = position.latitude;
      corners.heights[at] =
        moves_heights ? position.height : corners.heights[at];
    }
  });
}

void Reprojection::Side::Change(Corners& corners,
                                bool moves_heights) const noexcept {
  const Bounds bounds{corners.xs, corners.ys, corners.count};
  bool is_same = corners.is_same_served;
  const auto* const common = ShiftOf(
    [&](const Area& known) {
      const auto is_in = bounds.IsIn(known);
      is_same &= is_in.has_value();
      return is_in.value_or(false);
    },
    corners.are_served[0]);
  if (is_same) {
    Move(corners, 0, corners.count, common, moves_heights);
    return;
  }
  for (size_t at = 0; at != corners.count; ++at) {
    const auto longitude = Wrapped(corners.xs[at]);
    const auto latitude = corners.ys[at];
    const auto* const shift = ShiftOf(
      [&](const Area& known) { return known.Contains(longitude, latitude); },
      corners.are_served[at]);
    Move(corners, at, 1, shift, moves_heights);
  }
}

Reprojection::Reprojection(const ProjectionSpec& from, const ProjectionSpec& to)
  : _from{Projection::Make(from)},
    _to{Projection::Make(to)},
    _from_area{ServedArea(from)},
    _to_area{ServedArea(to)},
    _before{from.datum, SmallerOf(from.area, to.area), /*is_backwards=*/false},
    _after{to.datum, SmallerOf(from.area, to.area), /*is_backwards=*/true},
    _changes_datum{(!_before.shifts.empty() || !_after.shifts.empty()) &&
                   _before.shifts != _after.shifts},
    _changes_height{from.has_height && to.has_height} {}

void Reprojection::ChangeDatum(double* xs, double* ys, double* zs,
                               size_t count) const noexcept {
  Corners corners;
  for (size_t begin = 0; begin < count; begin += Corners::kMost) {
    corners.xs = xs + begin;
    corners.ys = ys + begin;
    corners.count = std::min(Corners::kMost, count - begin);
    for (size_t at = 0; at != corners.count; ++at) {
      const auto height = zs ? zs[begin + at] : 0;
      corners.heights[at] = std::isfinite(height) ? height : 0;
    }
    const Bounds bounds{corners.xs, corners.ys, corners.count};
    const auto in_from = bounds.IsIn(_from_area);
    const auto in_to = bounds.IsIn(_to_area);
    corners.is_same_served = in_from && in_to;
    for (size_t at = 0; at != corners.count; ++at) {
      const auto longitude = Wrapped(corners.xs[at]);
      const auto latitude = corners.ys[at];
      corners.are_served[at] = corners.is_same_served
                                 ? *in_from && *in_to
                                 : _from_area.Contains(longitude, latitude) &&
                                     _to_area.Contains(longitude, latitude);
    }
    _before.Change(corners, _changes_height);
    _after.Change(corners, _changes_height);
    for (size_t at = 0; zs && _changes_height && at != corners.count; ++at) {
      auto& height = zs[begin + at];
      height = std::isfinite(height) ? corners.heights[at] : height;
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
