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

#include "iresearch/utils/geo/wkb.hpp"

#include <absl/base/internal/endian.h>
#include <s2/s2latlng.h>
#include <s2/s2loop.h>
#include <s2/s2point.h>
#include <s2/s2point_array.h>
#include <s2/s2point_region.h>
#include <s2/s2pointutil.h>
#include <s2/s2polygon.h>
#include <s2/s2polyline.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <numbers>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/s2/multi_point_region.hpp"
#include "iresearch/utils/geo/s2/multi_polyline_region.hpp"
#include "iresearch/utils/geo/shape_container.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::geo {
namespace {

// EWKB type-flag bits (PostGIS extension).
constexpr uint32_t kEwkbSridFlag = 0x20000000;
constexpr uint32_t kEwkbZFlag = 0x80000000;
constexpr uint32_t kEwkbMFlag = 0x40000000;
constexpr int32_t kCRS84Srid = 4326;
constexpr size_t kWkbHeaderSize = sizeof(uint8_t) + sizeof(uint32_t);
constexpr size_t kWkbPointSize = 2 * sizeof(double);
constexpr uint32_t kMinRingVertices = 4;

// OGC SFA geometry type codes, masked to the low bits.
enum class WkbType : uint32_t {
  Point = 1,
  LineString = 2,
  Polygon = 3,
  MultiPoint = 4,
  MultiLineString = 5,
  MultiPolygon = 6,
  GeometryCollection = 7,

  Min = Point,
  Max = GeometryCollection,
};

// Byte-oriented cursor with typed little-/big-endian fixed-size readers.
// The cursor is the only stateful piece; templated readers are stateless
// lenses that share it by reference, so a sub-geometry can be parsed with
// a different LittleEndian value than the parent and the cursor advance
// flows back through the parent reader transparently.
class WkbCursor {
 public:
  enum class Source {
    Input,
    Index,
  };

  WkbCursor(std::string_view bytes, Source source) noexcept
    : _ptr{bytes.data()}, _end{bytes.data() + bytes.size()}, _source{source} {}

  bool NeedsValidation() const noexcept { return _source == Source::Input; }

  bool ReadByte(uint8_t& out) noexcept {
    if (_ptr >= _end) {
      return false;
    }
    out = static_cast<uint8_t>(*_ptr);
    ++_ptr;
    return true;
  }

  bool ReadU32LE(uint32_t& out) noexcept {
    if (static_cast<size_t>(_end - _ptr) < sizeof(uint32_t)) {
      return false;
    }
    out = absl::little_endian::Load32(_ptr);
    _ptr += sizeof(uint32_t);
    return true;
  }

  bool ReadU32BE(uint32_t& out) noexcept {
    if (static_cast<size_t>(_end - _ptr) < sizeof(uint32_t)) {
      return false;
    }
    out = absl::big_endian::Load32(_ptr);
    _ptr += sizeof(uint32_t);
    return true;
  }

  bool ReadDoubleLE(double& out) noexcept {
    if (static_cast<size_t>(_end - _ptr) < sizeof(double)) {
      return false;
    }
    out = absl::little_endian::Load<double>(_ptr);
    _ptr += sizeof(double);
    return true;
  }

  bool ReadDoubleBE(double& out) noexcept {
    if (static_cast<size_t>(_end - _ptr) < sizeof(double)) {
      return false;
    }
    out = absl::big_endian::Load<double>(_ptr);
    _ptr += sizeof(double);
    return true;
  }

  bool Skip(size_t size) noexcept {
    if (Remaining() < size) {
      return false;
    }
    _ptr += size;
    return true;
  }

  bool Empty() const noexcept { return _ptr >= _end; }

  size_t Remaining() const noexcept { return static_cast<size_t>(_end - _ptr); }

 private:
  const char* _ptr;
  const char* _end;
  Source _source;
};

// Stateless typed lens over a WkbCursor. `LittleEndian` is set at
// construction from the byte-order byte of the geometry currently being
// parsed (1 = LE, 0 = BE per OGC); the dispatch in ReadU32/ReadDouble
// collapses to an `if constexpr`, so the hot vertex loop is branch-free.
// Sub-geometries get their own instantiation via WithGeometryReader.
template<bool LittleEndian>
class WkbReader {
 public:
  explicit WkbReader(WkbCursor& cursor) noexcept : _cursor{&cursor} {}

  bool ReadU32(uint32_t& out) noexcept {
    if constexpr (LittleEndian) {
      return _cursor->ReadU32LE(out);
    } else {
      return _cursor->ReadU32BE(out);
    }
  }

  bool ReadDouble(double& out) noexcept {
    if constexpr (LittleEndian) {
      return _cursor->ReadDoubleLE(out);
    } else {
      return _cursor->ReadDoubleBE(out);
    }
  }

  bool ReadCount(uint32_t& out, size_t min_item_size) noexcept {
    return ReadU32(out) && out <= _cursor->Remaining() / min_item_size;
  }

  // WKB coordinate order is (lng, lat).
  bool ReadLatLng(S2LatLng& out) noexcept {
    double lng, lat;
    if (!ReadDouble(lng) || !ReadDouble(lat) ||
        !_cursor->Skip(_point_size - kWkbPointSize)) {
      return false;
    }
    out = S2LatLng::FromDegrees(lat, lng).Normalized();
    return true;
  }

  WkbCursor& cursor() noexcept { return *_cursor; }

  size_t PointSize() const noexcept { return _point_size; }

  void SetPointSize(size_t size) noexcept { _point_size = size; }

 private:
  WkbCursor* _cursor;
  size_t _point_size = kWkbPointSize;
};

// Reads the byte-order byte from the cursor (1 = LE, 0 = BE per OGC),
// resolves LittleEndian at compile time via irs::Resolve, constructs
// a WkbReader<LittleEndian> over the same cursor, and invokes `func`
// with that reader. Used both at the top level (ParseShapeWKB) and at
// every Multi* sub-geometry header so each sub-geometry can carry its
// own byte order per OGC.
template<typename Func>
void WithGeometryReader(WkbCursor& cursor, Func&& func) {
  uint8_t b;
  if (!cursor.ReadByte(b)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated byte-order byte"));
  }
  if (b > 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: bad byte-order byte"));
  }
  Resolve(b == 1, [&]<bool LittleEndian> IRS_FORCE_INLINE {
    WkbReader<LittleEndian> r{cursor};
    std::forward<Func>(func).template operator()<WkbReader<LittleEndian>>(r);
  });
}

// Read the type word + optional SRID and return the bare geometry type.
// The byte-order byte is consumed by WithGeometryReader before this is
// called -- the templated reader's Byteswap value already reflects it.
// Rejects non-CRS84 SRIDs.
template<typename R>
void ReadHeader(R& r, WkbType& type) {
  uint32_t raw_type;
  if (!r.ReadU32(raw_type)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated type word"));
  }
  const bool has_srid = (raw_type & kEwkbSridFlag) != 0;
  const uint32_t code = raw_type & 0x0000FFFF;
  const uint32_t bare = code % 1000;
  const uint32_t dimensions = code / 1000;
  if (bare < std::to_underlying(WkbType::Min) ||
      bare > std::to_underlying(WkbType::Max) || dimensions > 3) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("WKB: unsupported geometry type"));
  }
  const bool has_z = (dimensions & 1) != 0 || (raw_type & kEwkbZFlag) != 0;
  const bool has_m = (dimensions & 2) != 0 || (raw_type & kEwkbMFlag) != 0;
  r.SetPointSize(kWkbPointSize + (has_z + has_m) * sizeof(double));
  if (has_srid) {
    uint32_t srid;
    if (!r.ReadU32(srid)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("WKB: truncated SRID"));
    }
    if (static_cast<int32_t>(srid) != kCRS84Srid) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("WKB: only SRID 4326 (CRS84) is supported; got ", srid));
    }
  }
  type = static_cast<WkbType>(bare);
}

template<typename R>
void ReadPoint(R& r, S2LatLng& out) {
  if (!r.ReadLatLng(out)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated Point coordinates"));
  }
}

template<typename R>
void ReadLineStringVertices(R& r, std::vector<S2LatLng>& cache) {
  uint32_t count;
  if (!r.ReadCount(count, r.PointSize())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated LineString vertex count"));
  }
  cache.clear();
  cache.reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    S2LatLng ll;
    if (!r.ReadLatLng(ll)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("WKB: truncated LineString vertex ", i));
    }
    if (cache.empty() || cache.back() != ll) {
      cache.push_back(ll);
    }
  }
  if (count > 1 && cache.size() == 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("WKB: LineString has identical vertices only"));
  }
}

// Polygon = ring count + (ring = vertex count + vertices). First ring is
// outer; remaining rings are holes. S2Loop expects open rings (no duplicate
// closing vertex) -- WKB always includes it, so we drop the last vertex.
template<typename R>
void ReadPolygonLoops(R& r, std::vector<std::unique_ptr<S2Loop>>& out) {
  uint32_t ring_count;
  if (!r.ReadCount(ring_count,
                   sizeof(uint32_t) + kMinRingVertices * r.PointSize())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated Polygon ring count"));
  }
  irs::containers::ReserveMore(out, ring_count);
  S2Loop* first = nullptr;
  for (uint32_t i = 0; i < ring_count; ++i) {
    uint32_t vcount;
    if (!r.ReadCount(vcount, r.PointSize()) ||
        !std::in_range<int32_t>(vcount)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
        ERR_MSG("WKB: truncated Polygon ring-", i, " vertex count"));
    }
    if (vcount < kMinRingVertices) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("WKB: Polygon ring must have >= 4 vertices (closed); ring ", i,
                " has ", vcount));
    }
    auto pts =
      s2internal::MakeS2PointArrayForOverwrite(static_cast<int32_t>(vcount));
    int32_t count = 0;
    double west = std::numeric_limits<double>::infinity();
    double east = -west;
    S2LatLng ll;
    for (uint32_t v = 0; v < vcount; ++v) {
      if (!r.ReadLatLng(ll)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
          ERR_MSG("WKB: truncated Polygon ring-", i, " vertex ", v));
      }
      west = std::min(west, ll.lng().radians());
      east = std::max(east, ll.lng().radians());
      if (const auto point = ll.ToPoint();
          count == 0 || pts[count - 1] != point) {
        pts[count++] = point;
      }
    }
    auto loop =
      std::make_unique<S2Loop>(count - 1, std::move(pts), S2Debug::DISABLE);
    if (r.cursor().NeedsValidation() &&
        (loop->is_empty_or_full() || !loop->IsValid())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("WKB: Polygon ring-", i, " is not a valid ", "S2 loop"));
    }
    auto* current = loop.get();
    out.push_back(std::move(loop));
    if (!first) {
      const bool less_than_half_the_globe = east - west < std::numbers::pi;
      if (less_than_half_the_globe) {
        current->Normalize();
      }
      first = current;
      continue;
    }
    if (!first->Contains(*current)) {
      current->Invert();
      if (r.cursor().NeedsValidation() && !first->Contains(*current)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("WKB: Polygon ring-", i, " is not a hole in the outer ring"));
      }
    }
  }
}

template<typename R>
void ParseGeometry(R& r, ShapeContainer& region);

template<typename R>
void ParsePoint(R& r, ShapeContainer& region) {
  S2LatLng ll;
  ReadPoint(r, ll);
  region.reset(ll.ToPoint());
}

template<typename R>
void ParseLineString(R& r, ShapeContainer& region) {
  std::vector<S2LatLng> verts;
  ReadLineStringVertices(r, verts);
  std::vector<S2Point> pts;
  pts.reserve(verts.size());
  for (const auto& ll : verts) {
    pts.push_back(ll.ToPoint());
  }
  auto line = std::make_unique<S2Polyline>(pts, S2Debug::DISABLE);
  if (r.cursor().NeedsValidation() && !line->IsValid()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("WKB: LineString is not a valid S2Polyline"));
  }
  region.reset(std::move(line), ShapeContainer::Type::S2Polyline);
}

std::unique_ptr<S2Polygon> MakePolygon(
  std::vector<std::unique_ptr<S2Loop>>&& loops, WkbType type,
  const WkbCursor& cursor) {
  const bool validate = cursor.NeedsValidation() && loops.size() > 1;
  auto poly = std::make_unique<S2Polygon>(std::move(loops), S2Debug::DISABLE);
  if (S2Error error; validate && poly->FindValidationError(&error)) {
    const auto kind = type == WkbType::Polygon ? "Polygon" : "MultiPolygon";
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("WKB: ", kind, " is not a valid S2 polygon: ", error.message()));
  }
  return poly;
}

template<typename R>
void ParsePolygon(R& r, ShapeContainer& region) {
  std::vector<std::unique_ptr<S2Loop>> loops;
  ReadPolygonLoops(r, loops);
  region.reset(MakePolygon(std::move(loops), WkbType::Polygon, r.cursor()),
               ShapeContainer::Type::S2Polygon);
}

// Each Multi* member is a complete WKB sub-geometry with its own
// byte-order byte. WithGeometryReader consumes that BOM, resolves
// Byteswap at compile time, and constructs a fresh WkbReader<Sub>
// over the parent's cursor for the duration of the sub-parse. The
// outer reader (`r`) is unused inside the lambda but its cursor flows
// through transparently.
template<typename R>
void ParseMultiPoint(R& r, ShapeContainer& region) {
  uint32_t count;
  if (!r.ReadCount(count, kWkbHeaderSize + kWkbPointSize)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated MultiPoint count"));
  }
  auto multi = std::make_unique<S2MultiPointRegion>();
  multi->Impl().reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    WithGeometryReader(r.cursor(), [&]<typename Sub>(Sub& sub) {
      WkbType sub_type;
      ReadHeader(sub, sub_type);
      if (sub_type != WkbType::Point) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("WKB: MultiPoint member ", i, " is not a Point"));
      }
      S2LatLng ll;
      ReadPoint(sub, ll);
      multi->Impl().push_back(ll.ToPoint());
    });
  }
  region.reset(std::move(multi), ShapeContainer::Type::S2Multipoint);
}

template<typename R>
void ParseMultiLineString(R& r, ShapeContainer& region) {
  uint32_t count;
  if (!r.ReadCount(count, kWkbHeaderSize + sizeof(uint32_t))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated MultiLineString count"));
  }
  auto multi = std::make_unique<S2MultiPolylineRegion>();
  multi->Impl().reserve(count);
  // Reused across sub-iterations so per-line scratch allocations don't
  // hit the allocator inside the loop.
  std::vector<S2LatLng> verts;
  for (uint32_t i = 0; i < count; ++i) {
    WithGeometryReader(r.cursor(), [&]<typename Sub>(Sub& sub) {
      WkbType sub_type;
      ReadHeader(sub, sub_type);
      if (sub_type != WkbType::LineString) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("WKB: MultiLineString member ", i, " is not a LineString"));
      }
      ReadLineStringVertices(sub, verts);
      std::vector<S2Point> pts;
      pts.reserve(verts.size());
      for (const auto& ll : verts) {
        pts.push_back(ll.ToPoint());
      }
      S2Polyline line{pts, S2Debug::DISABLE};
      if (sub.cursor().NeedsValidation() && !line.IsValid()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("WKB: MultiLineString member ", i,
                                " is not a valid S2Polyline"));
      }
      multi->Impl().push_back(std::move(line));
    });
  }
  region.reset(std::move(multi), ShapeContainer::Type::S2Multipolyline);
}

template<typename R>
void ParseMultiPolygon(R& r, ShapeContainer& region) {
  uint32_t count;
  if (!r.ReadCount(count, kWkbHeaderSize + sizeof(uint32_t))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("WKB: truncated MultiPolygon count"));
  }
  // Flatten all member loops into one S2Polygon -- S2 handles disjoint
  // polygons natively through S2Polygon::InitNested.
  std::vector<std::unique_ptr<S2Loop>> all_loops;
  all_loops.reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    WithGeometryReader(r.cursor(), [&]<typename Sub>(Sub& sub) {
      WkbType sub_type;
      ReadHeader(sub, sub_type);
      if (sub_type != WkbType::Polygon) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("WKB: MultiPolygon member ", i, " is not a Polygon"));
      }
      ReadPolygonLoops(sub, all_loops);
    });
  }
  region.reset(
    MakePolygon(std::move(all_loops), WkbType::MultiPolygon, r.cursor()),
    ShapeContainer::Type::S2Polygon);
}

template<typename R>
void ParseGeometry(R& r, ShapeContainer& region) {
  WkbType type;
  ReadHeader(r, type);
  switch (type) {
    case WkbType::Point:
      return ParsePoint(r, region);
    case WkbType::LineString:
      return ParseLineString(r, region);
    case WkbType::Polygon:
      return ParsePolygon(r, region);
    case WkbType::MultiPoint:
      return ParseMultiPoint(r, region);
    case WkbType::MultiLineString:
      return ParseMultiLineString(r, region);
    case WkbType::MultiPolygon:
      return ParseMultiPolygon(r, region);
    case WkbType::GeometryCollection:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("WKB: GeometryCollection is not supported"));
  }
  THROW_SQL_ERROR(ERR_MSG("WKB: unreachable geometry type"));
}

bool ParseWkb(WkbCursor cursor, ShapeContainer& region) {
  try {
    WithGeometryReader(cursor,
                       [&]<typename R>(R& r) { ParseGeometry(r, region); });
    if (cursor.NeedsValidation() && !S2::IsUnitLength(region.centroid())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("WKB: degenerate geometry has no centroid"));
    }
    return true;
  } catch (const irs::SqlError&) {
    return false;
  }
}

}  // namespace

bool ParseShapeWKB(std::string_view bytes, ShapeContainer& region) {
  return ParseWkb({bytes, WkbCursor::Source::Input}, region);
}

bool ParseShapeWKBFromIndex(std::string_view bytes, ShapeContainer& region) {
  return ParseWkb({bytes, WkbCursor::Source::Index}, region);
}

}  // namespace irs::geo
