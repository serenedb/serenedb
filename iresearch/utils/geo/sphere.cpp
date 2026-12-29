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

#include "iresearch/utils/geo/sphere.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>
#include <optional>
#include <string>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geojson_reader.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::geo {
namespace {

using duckdb::GeometryExtent;
using duckdb::GeometryModel;
using duckdb::GeometryType;
using duckdb::idx_t;

constexpr double kHalfTurn = 180;
constexpr double kQuarterTurn = 90;
constexpr double kApexSlack = 1e-12;
constexpr double kAntipodal = 1e-12;
constexpr double kHalfSphere = 2 * std::numbers::pi;
constexpr double kAreaSlack = 1e-9;

struct Arc {
  Arc(double turn, double from, double to) noexcept {
    const auto delta = turn * kRadian;
    const auto half = std::sin(delta / 2);
    const auto swing = 2 * half * half;
    const auto climb = std::sin((to - from) * kRadian);
    const auto sin_to = std::sin(to * kRadian);
    const auto cos_to = std::cos(to * kRadian);
    sin_from = std::sin(from * kRadian);
    cos_from = std::cos(from * kRadian);
    across = cos_to * std::sin(delta);
    along = sin_from * sin_to + cos_from * cos_to * (1 - swing);
    up_from = climb + sin_from * cos_to * swing;
    up_to = sin_to * cos_from * swing - climb;
  }

  bool IsAntipodal() const noexcept {
    return along < 0 && std::hypot(across, up_from) < kAntipodal;
  }

  double Apex() const noexcept {
    const auto degrees = std::atan2(std::hypot(across * sin_from, up_from),
                                    std::abs(across * cos_from)) /
                         kRadian;
    return std::min(degrees + kApexSlack, kPole);
  }

  double sin_from;
  double cos_from;
  double across;
  double along;
  double up_from;
  double up_to;
};

bool IsOnGlobe(double x, double y) noexcept {
  return x >= kWestmost && x <= kEastmost && y >= -kPole && y <= kPole;
}

double WrapLongitude(double x) noexcept {
  if (!(x < kWestmost || x > kEastmost)) {
    return x;
  }
  const auto degrees = std::remainder(x, kFullCircle);
  return degrees == kWestmost ? kEastmost : degrees;
}

double FoldLatitude(double y) noexcept {
  if (!(y < -kPole || y > kPole)) {
    return y;
  }
  const auto degrees = std::remainder(y, kFullCircle);
  if (degrees > kPole) {
    return kHalfTurn - degrees;
  }
  return degrees < -kPole ? -kHalfTurn - degrees : degrees;
}

struct GlobeCheck {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    is_point = shape.type == duckdb::GeometryType::POINT ||
               shape.type == duckdb::GeometryType::MULTIPOINT;
  }
  void Part(const Vertices& vertices) noexcept {
    for (idx_t i = 0; i != vertices.size(); ++i) {
      const auto x = vertices.X(i);
      const auto y = vertices.Y(i);
      leaves |=
        !((x >= kWestmost) & (x <= kEastmost) & (y >= -kPole) & (y <= kPole)) &
        !(is_point && vertices.IsEmpty(i));
    }
  }
  void End() noexcept {}

  bool is_point = false;
  bool leaves = false;
};

struct GlobeWrap {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    is_point = shape.type == duckdb::GeometryType::POINT ||
               shape.type == duckdb::GeometryType::MULTIPOINT;
  }
  void Part(const Vertices& vertices) noexcept {
    for (idx_t i = 0; i != vertices.size(); ++i) {
      if (is_point && vertices.IsEmpty(i)) {
        continue;
      }
      const auto x = vertices.X(i);
      const auto y = vertices.Y(i);
      if (!std::isfinite(x) || !std::isfinite(y)) {
        is_finite = false;
        return;
      }
      Put(vertices, 0, i, WrapLongitude(x));
      Put(vertices, 1, i, FoldLatitude(y));
    }
  }
  void End() noexcept {}

  void Put(const Vertices& vertices, size_t axis, idx_t vertex,
           double value) const noexcept {
    duckdb::Store<double>(value, own + (vertices.DataAt(axis, vertex) - read));
  }

  duckdb::const_data_ptr_t read;
  duckdb::data_ptr_t own;
  bool is_point = false;
  bool is_finite = true;
};

std::optional<uint32_t> SridOfBinary(std::string_view ewkb) {
  constexpr auto kSrid = sizeof(uint8_t) + sizeof(uint32_t);
  if (ewkb.size() < kSrid + sizeof(uint32_t)) {
    return std::nullopt;
  }
  const auto read = [&](size_t at) {
    return ewkb[0] == 0 ? absl::big_endian::Load32(ewkb.data() + at)
                        : absl::little_endian::Load32(ewkb.data() + at);
  };
  return duckdb::WKBTypeCode{read(sizeof(uint8_t))}.has_srid
           ? std::optional{read(kSrid)}
           : std::nullopt;
}

bool AllOnGlobe(const duckdb::Vector& geometries, idx_t count) {
  const GeometryRows rows{geometries};
  GlobeCheck check;
  for (idx_t row = 0; row != count && !check.leaves; ++row) {
    if (rows.IsValid(row)) {
      rows.Read(row, check);
    }
  }
  return !check.leaves;
}

}  // namespace

double Sphere::Distance(const Position& from,
                        const Position& to) const noexcept {
  const auto turn = HalfTurn(ShorterTurn(from.longitude, to.longitude));
  const auto across = from.height.cos * to.height.cos;
  const auto climb = std::sin((to.latitude - from.latitude) * (kRadian / 2));
  const auto apart = climb * climb + across * turn.sin * turn.sin;
  if (apart <= 0.5) {
    return 2 * std::asin(std::sqrt(apart)) * _radius;
  }
  const auto sum = std::sin((to.latitude + from.latitude) * (kRadian / 2));
  const auto rest = sum * sum + across * turn.cos * turn.cos;
  return (std::numbers::pi - 2 * std::asin(std::sqrt(std::min(rest, 1.0)))) *
         _radius;
}

Direction HalfTurn(double degrees) noexcept {
  const auto radians = degrees * (kRadian / 2);
  return {std::sin(radians), std::cos(radians)};
}

double AreaToEquator(const Direction& half_turn, const Direction& from,
                     const Direction& to) noexcept {
  const auto from_part = 1 + from.cos;
  const auto to_part = 1 + to.cos;
  return 2 *
         std::atan2(half_turn.sin * (from.sin * to_part + to.sin * from_part),
                    half_turn.cos * (from_part * to_part + from.sin * to.sin));
}

double BulgeOf(double turn) noexcept {
  constexpr double kFactor = kRadian / 14;
  return std::abs(turn) <= kQuarterTurn ? turn * turn * kFactor : kPole;
}

void SphereBox::Part(const Vertices& vertices) noexcept {
  if (_type == GeometryType::POINT || _type == GeometryType::MULTIPOINT) {
    AddPoints(vertices);
  } else if (vertices.size() == 0) {
    _empty = true;
  } else {
    AddLine(vertices);
    _shell = false;
  }
}

void SphereBox::Add(Longitudes longitudes, double south,
                    double north) noexcept {
  auto part = GeometryExtent::Empty();
  part.SetLongitudes(north >= kPole || south <= -kPole ? Longitudes::All()
                                                       : longitudes);
  part.y_min = south;
  part.y_max = north;
  _extent.Merge(part, GeometryModel::SPHERE);
}

void SphereBox::AddHeights(const Vertices& vertices, idx_t vertex) noexcept {
  auto part = GeometryExtent::Empty();
  if (vertices.Has(2)) {
    part.z_min = part.z_max = vertices.At(2, vertex);
  }
  if (vertices.Has(3)) {
    part.m_min = part.m_max = vertices.At(3, vertex);
  }
  _extent.Merge(part, GeometryModel::SPHERE);
}

void SphereBox::AddPoints(const Vertices& vertices) noexcept {
  for (idx_t i = 0; i != vertices.size(); ++i) {
    if (vertices.IsEmpty(i)) {
      _empty = true;
      continue;
    }
    const auto x = vertices.X(i);
    const auto y = vertices.Y(i);
    if (IsOnGlobe(x, y)) {
      Add({x, x}, y, y);
    } else {
      Add(Longitudes::All(), -kPole, kPole);
    }
    AddHeights(vertices, i);
    ++_vertices;
  }
}

void SphereBox::AddLine(const Vertices& vertices) noexcept {
  const auto count = vertices.size();
  _vertices += static_cast<uint32_t>(count);
  for (idx_t i = 0; (vertices.Has(2) || vertices.Has(3)) && i != count; ++i) {
    AddHeights(vertices, i);
  }

  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  Longitudes longitudes{kInfinity, -kInfinity};
  double south = kInfinity;
  double north = -kInfinity;
  double widest = 0;
  bool on_globe = true;
  auto before = vertices.X(_type == GeometryType::POLYGON ? count - 1 : 0);
  for (idx_t i = 0; i != count; ++i) {
    const auto x = vertices.X(i);
    const auto y = vertices.Y(i);
    longitudes.west = std::min(longitudes.west, x);
    longitudes.east = std::max(longitudes.east, x);
    south = std::min(south, y);
    north = std::max(north, y);
    widest = std::max(widest, std::abs(x - before));
    on_globe &= IsOnGlobe(x, y);
    before = x;
  }
  if (!on_globe) {
    Add(Longitudes::All(), -kPole, kPole);
    return;
  }

  const auto for_each_edge = [&](auto&& edge) {
    for (idx_t i = 1; i != count; ++i) {
      edge(i - 1, i);
    }
    if (_type == GeometryType::POLYGON) {
      edge(count - 1, idx_t{0});
    }
  };
  if (widest >= kHalfTurn) {
    longitudes = {vertices.X(0), vertices.X(0)};
    for_each_edge([&](idx_t from, idx_t to) {
      const auto turn = ShorterTurn(vertices.X(from), vertices.X(to));
      const auto edge = [&] -> Longitudes {
        if (std::abs(turn) == kHalfTurn) {
          return Longitudes::All();
        }
        return turn < 0 ? Longitudes{vertices.X(to), vertices.X(from)}
                        : Longitudes{vertices.X(from), vertices.X(to)};
      }();
      longitudes = longitudes.Merged(edge);
    });
  }

  bool everywhere = false;
  for_each_edge([&](idx_t from, idx_t to) {
    const auto y_from = vertices.Y(from);
    const auto y_to = vertices.Y(to);
    const auto turn = ShorterTurn(vertices.X(from), vertices.X(to));
    const auto bulge = BulgeOf(turn);
    if (std::max(y_from, y_to) + bulge <= north &&
        std::min(y_from, y_to) - bulge >= south) {
      return;
    }
    const Arc arc{turn, y_from, y_to};
    if (arc.IsAntipodal()) {
      everywhere = true;
    } else if (arc.up_from > 0 && arc.up_to > 0) {
      north = std::max(north, arc.Apex());
    } else if (arc.up_from < 0 && arc.up_to < 0) {
      south = std::min(south, -arc.Apex());
    }
  });

  if (_shell && longitudes.Width() >= kHalfTurn) {
    double winding = 0;
    double area = 0;
    for_each_edge([&](idx_t from, idx_t to) {
      const auto turn = ShorterTurn(vertices.X(from), vertices.X(to));
      winding += turn;
      area +=
        AreaToEquator(HalfTurn(turn), Direction::OfDegrees(vertices.Y(from)),
                      Direction::OfDegrees(vertices.Y(to)));
    });
    const auto turns = std::round(winding / kFullCircle);
    if (turns == 0) {
      everywhere |= std::abs(area) > kHalfSphere - kAreaSlack;
    } else if (std::abs(turns) == 1) {
      const auto northward = turns * area;
      north = northward >= -kAreaSlack ? kPole : north;
      south = northward <= kAreaSlack ? -kPole : south;
    } else {
      everywhere = true;
    }
  }
  if (everywhere) {
    Add(Longitudes::All(), -kPole, kPole);
  } else {
    Add(longitudes, south, north);
  }
}

uint32_t ExtendOnSphere(const duckdb::string_t& wkb, GeometryExtent& extent,
                        bool& has_any_empty) {
  SphereBox box;
  BlobStream{wkb, box}.Read();
  extent.Merge(box.Extent(), GeometryModel::SPHERE);
  has_any_empty |= box.HasEmpty();
  return box.VertexCount();
}

GeometryExtent CoverArcs(const GeometryExtent& vertices) {
  if (vertices.IsEmptyXY()) {
    return vertices;
  }
  auto arcs = vertices;
  const bool on_globe = IsOnGlobe(vertices.x_min, vertices.y_min) &&
                        IsOnGlobe(vertices.x_max, vertices.y_max);
  const auto width = on_globe ? vertices.GetLongitudes().Width() : kFullCircle;
  if (width >= kHalfTurn) {
    arcs.y_min = -kPole;
    arcs.y_max = kPole;
  } else {
    const auto bulge = BulgeOf(width);
    arcs.y_min = std::max(vertices.y_min - bulge, -kPole);
    arcs.y_max = std::min(vertices.y_max + bulge, kPole);
  }
  if (arcs.y_min == -kPole || arcs.y_max == kPole) {
    arcs.SetLongitudes(Longitudes::All());
  }
  return arcs;
}

GeometryExtent SphereToPlane(const GeometryExtent& extent) {
  if (!extent.HasX()) {
    return extent;
  }
  auto plane = extent;
  if (extent.x_min > extent.x_max || extent.x_min == kWestmost ||
      extent.x_max == kEastmost) {
    plane.SetLongitudes(Longitudes::All());
  } else {
    plane.x_min = std::max(extent.x_min - kLongitudeSlack, kWestmost);
    plane.x_max = std::min(extent.x_max + kLongitudeSlack, kEastmost);
  }
  return plane;
}

std::optional<uint32_t> SridOf(std::string_view input) {
  constexpr size_t kHexDigits =
    2 * (sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t));
  if (input.empty()) {
    return std::nullopt;
  }
  if (input[0] <= 1) {
    return SridOfBinary(input);
  }
  if (input[0] == '{') {
    return GeoJsonReader::SridOfText(input);
  }
  if (input[0] == '0') {
    std::string ewkb;
    return absl::HexStringToBytes(input.substr(0, kHexDigits), &ewkb)
             ? SridOfBinary(ewkb)
             : std::nullopt;
  }
  input = absl::StripLeadingAsciiWhitespace(input);
  uint32_t srid = 0;
  if (!absl::StartsWithIgnoreCase(input, "SRID") ||
      !absl::SimpleAtoi(input.substr(input.find('=') + 1,
                                     input.find(';') - input.find('=') - 1),
                        &srid)) {
    return std::nullopt;
  }
  return srid;
}

bool HasProjectedSrid(std::string_view input) {
  const auto srid = SridOf(input);
  return srid && duckdb::CoordinateReferenceSystem::IsProjected(*srid);
}

void ThrowOffGlobe() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(kOnlyFinite));
}

bool TryOntoGlobe(duckdb::string_t& shape, duckdb::StringHeap& heap,
                  std::string& error) {
  GlobeCheck check;
  BlobStream{shape, check}.Read();
  if (!check.leaves) {
    return true;
  }
  auto wrapped = heap.CopyBlob(shape);
  GlobeWrap wrap{
    .read = duckdb::const_data_ptr_cast(shape.GetData()),
    .own = duckdb::data_ptr_cast(wrapped.GetDataWriteable()),
  };
  BlobStream{shape, wrap}.Read();
  if (!wrap.is_finite) {
    error = kOnlyFinite;
    return false;
  }
  wrapped.Finalize();
  shape = wrapped;
  return true;
}

duckdb::string_t OntoGlobe(duckdb::string_t shape, duckdb::StringHeap& heap) {
  if (std::string error; !TryOntoGlobe(shape, heap, error)) {
    ThrowOffGlobe();
  }
  return shape;
}

bool OntoGlobe(const duckdb::Vector& geometries, idx_t count,
               duckdb::Vector& result,
               absl::FunctionRef<void(std::string_view error)> on_error) {
  if (AllOnGlobe(geometries, count)) {
    result.Reinterpret(geometries);
    return true;
  }
  auto& heap = duckdb::StringVector::GetStringHeap(result);
  std::string error;
  bool all_moved = true;
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    geometries, result, count,
    [&](duckdb::string_t shape) -> std::optional<duckdb::string_t> {
      if (!TryOntoGlobe(shape, heap, error)) {
        on_error(error);
        all_moved = false;
        return std::nullopt;
      }
      return shape;
    });
  duckdb::StringVector::AddHeapReference(result, geometries);
  return all_moved;
}

}  // namespace irs::geo
