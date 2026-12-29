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

#include "iresearch/utils/geo/coordinate_system.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>

#include <array>
#include <cmath>
#include <iterator>
#include <span>

#include "iresearch/utils/geo/coordinate_system_tables.hpp"
#include "iresearch/utils/geo/projection_methods.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"

namespace irs::geo {
namespace {

using Kind = CoordinateSystem::Kind;

Kind KindOf(const tables::GeodeticRow& row) noexcept {
  const auto& axes = tables::kAxisSets[row.axes];
  if (tables::kAxes[axes.first].direction == AxisDirection::GeocentricX) {
    return Kind::Geocentric;
  }
  return axes.count == 3 ? Kind::Geographic3D : Kind::Geographic;
}

template<typename Row, size_t N>
const Row* FindRow(const Row (&rows)[N], uint32_t srid) noexcept {
  const auto* found = absl::c_lower_bound(
    rows, srid,
    [](const Row& row, uint32_t wanted) { return row.srid < wanted; });
  return found != std::end(rows) && found->srid == srid ? found : nullptr;
}

std::span<const tables::AxisRow> AxesOf(uint8_t axes) noexcept {
  const auto& row = tables::kAxisSets[axes];
  return {tables::kAxes + row.first, row.count};
}

bool IsNorthThenEast(std::span<const tables::AxisRow> axes) noexcept {
  return axes[0].direction == AxisDirection::North &&
         axes[1].direction == AxisDirection::East;
}

AxisOrder OrderOf(std::span<const tables::AxisRow> axes) noexcept {
  const auto& first = axes[0];
  const auto& second = axes[1];
  if (first.direction == second.direction) {
    return AxisOrder::EastNorth;
  }
  switch (first.direction) {
    case AxisDirection::North:
      return second.direction == AxisDirection::West ? AxisOrder::NorthWest
                                                     : AxisOrder::EastNorth;
    case AxisDirection::South:
      return second.direction == AxisDirection::West ? AxisOrder::SouthWest
                                                     : AxisOrder::SouthEast;
    case AxisDirection::West:
      return second.direction == AxisDirection::South ? AxisOrder::WestSouth
                                                      : AxisOrder::WestNorth;
    default:
      return second.direction == AxisDirection::South ? AxisOrder::EastSouth
                                                      : AxisOrder::EastNorth;
  }
}

double DegreesOf(const tables::UnitRow& unit) noexcept {
  return unit.factor == 0 ? 1 : DegreesPerUnit(unit.factor);
}

Datum DatumOf(const tables::GeodeticRow& row) noexcept {
  const auto& datum = tables::kDatums[row.datum];
  const auto& ellipsoid = tables::kEllipsoids[datum.ellipsoid];
  const auto& meridian = tables::kMeridians[datum.meridian];
  return {
    .radius = ellipsoid.radius,
    .flattening =
      ellipsoid.inverse_flattening == 0 ? 0 : 1 / ellipsoid.inverse_flattening,
    .meridian = meridian.longitude * DegreesOf(tables::kUnits[meridian.unit]),
    .known = {tables::kShifts + row.first_shift, row.shifts}};
}

}  // namespace

std::optional<CoordinateSystem> CoordinateSystem::Find(uint32_t srid) noexcept {
  if (const auto* row = FindRow(tables::kProjecteds, srid)) {
    return CoordinateSystem{Kind::Projected,
                            static_cast<size_t>(row - tables::kProjecteds)};
  }
  if (const auto* row = FindRow(tables::kGeodetics, srid)) {
    return CoordinateSystem{KindOf(*row),
                            static_cast<size_t>(row - tables::kGeodetics)};
  }
  if (const auto* row = FindRow(tables::kCompounds, srid)) {
    return CoordinateSystem{Kind::Compound,
                            static_cast<size_t>(row - tables::kCompounds)};
  }
  return std::nullopt;
}

uint32_t CoordinateSystem::SridOf(std::string_view identifier) noexcept {
  constexpr uint32_t kWgs84 = 4326;
  if (absl::EqualsIgnoreCase(identifier, "CRS:84")) {
    return kWgs84;
  }
  if (absl::StartsWithIgnoreCase(identifier, "OGC:")) {
    const auto system = OfOgc(identifier.substr(4));
    return system ? system->Srid() : 0;
  }
  constexpr std::array<std::string_view, 4> kNumbered = {"", "EPSG", "ESRI",
                                                         "SRID"};
  const auto colon = identifier.find(':');
  const auto authority = colon == std::string_view::npos
                           ? std::string_view{}
                           : identifier.substr(0, colon);
  uint32_t srid = 0;
  return absl::c_any_of(kNumbered,
                        [&](std::string_view known) {
                          return absl::EqualsIgnoreCase(authority, known);
                        }) &&
             absl::SimpleAtoi(identifier.substr(colon + 1), &srid)
           ? srid
           : 0;
}

std::optional<CoordinateSystem> CoordinateSystem::Named(
  std::string_view name) noexcept {
  std::optional<CoordinateSystem> found;
  for (size_t at = 0; at != Count(); ++at) {
    const auto system = At(at);
    if (!absl::EqualsIgnoreCase(system.Name(), name)) {
      continue;
    }
    if (!system.IsDeprecated()) {
      return system;
    }
    if (!found) {
      found = system;
    }
  }
  return found;
}

size_t CoordinateSystem::Count() noexcept {
  return std::size(tables::kGeodetics) + std::size(tables::kProjecteds) +
         std::size(tables::kCompounds);
}

CoordinateSystem CoordinateSystem::At(size_t index) noexcept {
  if (index < std::size(tables::kGeodetics)) {
    return {KindOf(tables::kGeodetics[index]), index};
  }
  index -= std::size(tables::kGeodetics);
  if (index < std::size(tables::kProjecteds)) {
    return {Kind::Projected, index};
  }
  return {Kind::Compound, index - std::size(tables::kProjecteds)};
}

std::string_view CoordinateSystem::Registries() noexcept {
  return tables::kRegistries;
}

uint32_t CoordinateSystem::Srid() const noexcept {
  switch (_kind) {
    case Kind::Projected:
      return tables::kProjecteds[_row].srid;
    case Kind::Compound:
      return tables::kCompounds[_row].srid;
    default:
      return tables::kGeodetics[_row].srid;
  }
}

std::string_view CoordinateSystem::Authority() const noexcept {
  const bool is_esri =
    _kind == Kind::Projected
      ? tables::kProjecteds[_row].is_esri
      : _kind != Kind::Compound && tables::kGeodetics[_row].is_esri;
  return is_esri ? "ESRI" : "EPSG";
}

std::string_view CoordinateSystem::Name() const noexcept {
  switch (_kind) {
    case Kind::Projected:
      return tables::Text(tables::kProjecteds[_row].name);
    case Kind::Compound:
      return tables::Text(tables::kCompounds[_row].name);
    default:
      return tables::Text(tables::kGeodetics[_row].name);
  }
}

bool CoordinateSystem::IsDeprecated() const noexcept {
  switch (_kind) {
    case Kind::Projected:
      return tables::kProjecteds[_row].is_deprecated;
    case Kind::Compound:
      return tables::kCompounds[_row].is_deprecated;
    default:
      return tables::kGeodetics[_row].is_deprecated;
  }
}

Area CoordinateSystem::AreaOfUse() const noexcept {
  switch (_kind) {
    case Kind::Projected:
      return tables::kAreas[tables::kProjecteds[_row].area];
    case Kind::Compound:
      return tables::kAreas[tables::kCompounds[_row].area];
    default:
      return tables::kAreas[tables::kGeodetics[_row].area];
  }
}

CoordinateSystem CoordinateSystem::Horizontal() const noexcept {
  return _kind == Kind::Compound ? *Find(tables::kCompounds[_row].horizontal)
                                 : *this;
}

bool CoordinateSystem::IsNorthFirst() const noexcept {
  const auto flat = Horizontal();
  const auto axes =
    AxesOf(flat._kind == Kind::Projected ? tables::kProjecteds[flat._row].axes
                                         : tables::kGeodetics[flat._row].axes);
  return IsNorthThenEast(axes);
}

uint32_t CoordinateSystem::GeodeticRow() const noexcept {
  const auto flat = Horizontal();
  return flat._kind == Kind::Projected ? tables::kProjecteds[flat._row].base
                                       : flat._row;
}

Datum CoordinateSystem::GetDatum() const noexcept {
  return DatumOf(tables::kGeodetics[GeodeticRow()]);
}

std::string_view CoordinateSystem::Body() const noexcept {
  const auto& datum = tables::kDatums[tables::kGeodetics[GeodeticRow()].datum];
  return tables::Text(tables::kEllipsoids[datum.ellipsoid].body);
}

std::optional<ProjectionSpec> CoordinateSystem::Spec() const noexcept {
  const auto flat = Horizontal();
  if (flat._kind != Kind::Projected) {
    const auto& row = tables::kGeodetics[flat._row];
    const auto datum = DatumOf(row);
    ProjectionSpec spec{.datum = datum,
                        .radius = datum.radius,
                        .flattening = datum.flattening,
                        .area = AreaOfUse(),
                        .has_height = flat._kind != Kind::Geographic};
    const auto& unit = tables::kUnits[AxesOf(row.axes)[0].unit];
    if (flat._kind == Kind::Geocentric) {
      spec.kind = ProjectionSpec::Kind::Geocentric;
      spec.unit = unit.factor;
    } else {
      spec.angle_unit = DegreesOf(unit);
    }
    return spec;
  }
  const auto& row = tables::kProjecteds[flat._row];
  const auto& conversion = tables::kConversions[row.conversion];
  const auto& method = tables::kMethods[conversion.method];
  const auto axes = AxesOf(row.axes);
  ProjectionParameters parameters;
  const auto degrees = DegreesOf(tables::kUnits[conversion.angle_unit]);
  const auto metres = tables::kUnits[conversion.length_unit].factor;
  for (uint8_t at = 0; at != method.parameters; ++at) {
    const auto value = tables::kValues[conversion.first_value + at];
    const auto& parameter =
      tables::kParameters[tables::kMethodParameters[method.first_parameter +
                                                    at]];
    if (!std::isnan(value)) {
      parameters.Set(parameter.code, value, degrees, metres);
    }
  }
  auto spec =
    parameters.Spec(method.code, DatumOf(tables::kGeodetics[row.base]));
  if (spec) {
    spec->unit = tables::kUnits[axes[0].unit].factor;
    spec->axes = OrderOf(axes);
    spec->area = AreaOfUse();
  }
  return spec;
}

}  // namespace irs::geo
