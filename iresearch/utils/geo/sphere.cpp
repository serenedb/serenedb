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
#include "iresearch/utils/debug/assert.hpp"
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

void Sphere::Distances(std::span<const Point> from, std::span<const Point> to,
                       double* lengths) const noexcept {
  const auto sphere = *this;
  const auto fill = [&](const auto& start) IRS_FORCE_INLINE {
    for (size_t at = 0; at != to.size(); ++at) {
      lengths[at] = sphere.Distance(start(at), sphere.At(to[at].x, to[at].y));
    }
  };
  if (from.size() == 1) {
    const auto start = At(from[0].x, from[0].y);
    fill([&](size_t) IRS_FORCE_INLINE { return start; });
  } else {
    SDB_ASSERT(from.size() == to.size());
    fill([&](size_t at)
           IRS_FORCE_INLINE { return sphere.At(from[at].x, from[at].y); });
  }
}

void Sphere::Lengths(const double* __restrict xs, const double* __restrict ys,
                     size_t edges, double* __restrict lengths) const noexcept {
  const auto sphere = *this;
  auto from = sphere.At(xs[0], ys[0]);
  for (size_t at = 0; at != edges; ++at) {
    const auto to = sphere.At(xs[at + 1], ys[at + 1]);
    lengths[at] = sphere.Distance(from, to);
    from = to;
  }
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

void SphereBox::AddHeights(const Vertices& vertices) noexcept {
  const auto add = [&](size_t axis, double& min, double& max) {
    if (!vertices.Has(axis)) {
      return;
    }
    auto least = min;
    auto most = max;
    bool is_known = true;
    for (idx_t vertex = 0; vertex != vertices.size(); ++vertex) {
      const auto value = vertices.At(axis, vertex);
      least = std::min(least, value);
      most = std::max(most, value);
      is_known &= !std::isnan(value) || vertices.IsEmpty(vertex);
    }
    min = is_known ? least : GeometryExtent::UNKNOWN_MIN;
    max = is_known ? most : GeometryExtent::UNKNOWN_MAX;
  };
  add(2, _extent.z_min, _extent.z_max);
  add(3, _extent.m_min, _extent.m_max);
}

void SphereBox::AddPoints(const Vertices& vertices) noexcept {
  AddHeights(vertices);
  for (idx_t i = 0; i != vertices.size(); ++i) {
    if (vertices.IsEmpty(i)) {
      _empty = true;
      continue;
    }
    const auto x = vertices.X(i);
    const auto y = vertices.Y(i);
    SDB_ASSERT(IsOnGlobe(x, y));
    Add({x, x}, y, y);
    ++_vertices;
  }
}

void SphereBox::AddLine(const Vertices& vertices) noexcept {
  const auto count = vertices.size();
  _vertices += static_cast<uint32_t>(count);
  AddHeights(vertices);

  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  Longitudes longitudes{kInfinity, -kInfinity};
  double south = kInfinity;
  double north = -kInfinity;
  double widest = 0;
  auto before = vertices.X(_type == GeometryType::POLYGON ? count - 1 : 0);
  for (idx_t i = 0; i != count; ++i) {
    const auto x = vertices.X(i);
    const auto y = vertices.Y(i);
    longitudes.west = std::min(longitudes.west, x);
    longitudes.east = std::max(longitudes.east, x);
    south = std::min(south, y);
    north = std::max(north, y);
    widest = std::max(widest, std::abs(x - before));
    SDB_ASSERT(IsOnGlobe(x, y));
    before = x;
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
      area += AreaToEquator(turn, Turn::OfDegrees(vertices.Y(from)),
                            Turn::OfDegrees(vertices.Y(to)));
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
  if (static_cast<uint8_t>(input[0]) <= 1) {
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
