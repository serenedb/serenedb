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

#include "iresearch/utils/geo/shape_writer.hpp"

#include <absl/base/internal/endian.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <limits>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::geo {

using duckdb::GeometryShape;
using duckdb::GeometryType;
using duckdb::idx_t;

void ShapeWriter::Expect(size_t bytes) {
  containers::ReserveMore(_bytes, bytes);
}

char* ShapeWriter::Reserve(size_t bytes) {
  const auto size = _bytes.size();
  if (size + bytes > _bytes.capacity()) {
    containers::ReserveMore(_bytes, bytes);
  }
  _bytes.resize(size + bytes);
  return _bytes.data() + size;
}

void ShapeWriter::Header(GeometryShape shape) {
  auto* to = Reserve(duckdb::WKBTypeCode::HEADER_SIZE);
  *to = 1;
  absl::little_endian::Store32(
    to + 1, duckdb::WKBTypeCode::Encode(shape.type, shape.vertex));
}

void ShapeWriter::Count(uint32_t count) {
  absl::little_endian::Store32(Reserve(sizeof(uint32_t)), count);
}

void ShapeWriter::Coordinates(const Vertices& vertices, bool has_headers) {
  std::array<size_t, kAxes> axes{};
  size_t width = 0;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (HasAxis(_shape.vertex, axis)) {
      axes[width++] = axis;
    }
  }
  constexpr auto kHeader = duckdb::WKBTypeCode::HEADER_SIZE;
  const auto before = has_headers ? kHeader : 0;
  const auto stride = before + width * sizeof(double);
  const auto count = vertices.size();
  auto* to = Reserve(count * stride);
  const bool points = _shape.type == GeometryType::POINT ||
                      _shape.type == GeometryType::MULTIPOINT;
  const auto code =
    duckdb::WKBTypeCode::Encode(GeometryType::POINT, _shape.vertex);
  for (idx_t vertex = 0; has_headers && vertex != count; ++vertex) {
    auto* const header = to + vertex * stride;
    *header = 1;
    absl::little_endian::Store32(header + 1, code);
  }
  for (size_t at = 0; at != width; ++at) {
    const auto axis = axes[at];
    auto* out = to + before + at * sizeof(double);
    const bool has = vertices.Has(axis);
    for (idx_t vertex = 0; vertex != count; ++vertex) {
      const auto value = [&] {
        if (has) {
          return vertices.At(axis, vertex);
        }
        return points && vertices.IsEmpty(vertex)
                 ? std::numeric_limits<double>::quiet_NaN()
                 : _missing[axis];
      }();
      std::memcpy(out, &value, sizeof(double));
      out += stride;
    }
  }
}

void ShapeWriter::DropRing() noexcept {
  auto* const parts = _bytes.data() + _parts_at;
  absl::little_endian::Store32(parts, absl::little_endian::Load32(parts) - 1);
}

void ShapeWriter::Begin(GeometryShape shape, uint32_t parts) {
  _shape = shape;
  Header(shape);
  if (shape.type != GeometryType::POINT &&
      shape.type != GeometryType::LINESTRING) {
    _parts_at = _bytes.size();
    Count(parts);
  }
}

void ShapeWriter::Part(const Vertices& vertices) {
  using enum GeometryType;
  switch (_shape.type) {
    case POINT:
      Coordinates(vertices, /*has_headers=*/false);
      break;
    case MULTIPOINT:
      Coordinates(vertices, /*has_headers=*/true);
      break;
    case MULTILINESTRING:
      Header({LINESTRING, _shape.vertex});
      [[fallthrough]];
    case LINESTRING:
      Count(static_cast<uint32_t>(vertices.size()));
      Coordinates(vertices, /*has_headers=*/false);
      break;
    default:
      if (vertices.size() == 0) {
        DropRing();
        break;
      }
      Count(static_cast<uint32_t>(vertices.size()));
      Coordinates(vertices, /*has_headers=*/false);
  }
}

size_t ShapeWriter::BeginParts() {
  const auto at = _bytes.size();
  Reserve(duckdb::WKBTypeCode::HEADER_SIZE + sizeof(uint32_t));
  return at;
}

void ShapeWriter::EndParts(size_t at, GeometryShape shape, uint32_t count) {
  auto* const to = _bytes.data() + at;
  *to = 1;
  absl::little_endian::Store32(
    to + 1, duckdb::WKBTypeCode::Encode(shape.type, shape.vertex));
  absl::little_endian::Store32(to + duckdb::WKBTypeCode::HEADER_SIZE, count);
}

void ShapeWriter::Empty(GeometryShape shape) {
  Begin(shape, 0);
  if (shape.type == GeometryType::POINT) {
    constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
    constexpr std::array kNowhere{kNaN, kNaN, kNaN, kNaN};
    const auto* at = duckdb::const_data_ptr_cast(kNowhere.data());
    Part(Vertices{{at, at, at, at}, sizeof(kNowhere), 1});
  } else if (shape.type == GeometryType::LINESTRING) {
    Part(Vertices{{}, sizeof(double), 0});
  }
  End();
}

duckdb::string_t ShapeWriter::Finish() {
  SDB_ASSERT(!_bytes.empty());
  const auto blob = _heap.AddBlob(_bytes.data(), _bytes.size());
  _bytes.clear();
  return blob;
}

duckdb::string_t ShapeWriter::Point(const geo::Point& point) {
  Begin({GeometryType::POINT, duckdb::VertexType::XY}, 1);
  Part(VerticesOf(std::span{&point, 1}));
  return Finish();
}

duckdb::string_t ShapeWriter::Point(const Vertex& vertex) {
  const GeometryShape shape{GeometryType::POINT, vertex.axes};
  if (vertex.empty) {
    Empty(shape);
  } else {
    Begin(shape, 1);
    Part(VerticesOf(vertex));
  }
  return Finish();
}

duckdb::string_t ShapeWriter::Line(std::span<const geo::Point> points) {
  Begin({GeometryType::LINESTRING, duckdb::VertexType::XY}, 1);
  Part(VerticesOf(points));
  return Finish();
}

duckdb::string_t ShapeWriter::Rectangle(const Box& box) {
  const auto& [low, high] = box;
  const std::array<geo::Point, 5> ring{
    low, {low.x, high.y}, high, {high.x, low.y}, low};
  Begin({GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
  Part(VerticesOf(ring));
  return Finish();
}

duckdb::string_t ShapeWriter::Collection(
  GeometryShape shape, std::span<const duckdb::string_t> parts) {
  Begin(shape, static_cast<uint32_t>(parts.size()));
  for (const auto& part : parts) {
    Append(part);
  }
  return Finish();
}

void ShapeWriter::Append(const duckdb::string_t& shape) {
  std::memcpy(Reserve(shape.GetSize()), shape.GetData(), shape.GetSize());
}

}  // namespace irs::geo
