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

#include "server/function/spatial/boost/serde.hpp"

#include <cmath>
#include <limits>
#include <utility>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/spatial/util/binary_reader.hpp"
#include "server/function/spatial/util/binary_writer.hpp"

namespace duckdb {
namespace {

struct Header {
  uint32_t type;
  uint32_t vertex_size;
};

Header ReadHeader(BinaryReader& reader) {
  if (reader.Read<uint8_t>() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("Only little-endian WKB is supported"));
  }
  const WKBTypeCode type_code(reader.Read<uint32_t>());
  return Header{type_code.type_id, GetDimensions(type_code.GetVertexType())};
}

BoostPoint ReadVertex(BinaryReader& reader, const uint32_t vertex_size) {
  const auto x = reader.Read<double>();
  const auto y = reader.Read<double>();
  for (uint32_t i = 2; i < vertex_size; i++) {
    reader.Read<double>();
  }
  return BoostPoint{x, y};
}

template<typename RING>
void ReadRing(BinaryReader& reader, const uint32_t vertex_size, RING& out) {
  const auto count = reader.Read<uint32_t>();
  out.reserve(count);
  for (uint32_t i = 0; i < count; i++) {
    out.push_back(ReadVertex(reader, vertex_size));
  }
}

BoostPolygon ReadPolygon(BinaryReader& reader, const uint32_t vertex_size) {
  BoostPolygon poly;
  const auto ring_count = reader.Read<uint32_t>();
  if (ring_count == 0) {
    return poly;
  }
  ReadRing(reader, vertex_size, poly.outer());
  poly.inners().resize(ring_count - 1);
  for (uint32_t i = 1; i < ring_count; i++) {
    ReadRing(reader, vertex_size, poly.inners()[i - 1]);
  }
  return poly;
}

void ReadSingle(BinaryReader& reader, irs::TrackedVector<BoostSingle>& out);

// A nested GEOMETRYCOLLECTION is flattened into the outer one: Boost.Geometry
// has no recursive collection type, and for every operation we support the
// nesting carries no meaning.
void ReadCollectionParts(BinaryReader& reader,
                         irs::TrackedVector<BoostSingle>& out) {
  const auto part_count = reader.Read<uint32_t>();
  for (uint32_t i = 0; i < part_count; i++) {
    ReadSingle(reader, out);
  }
  std::erase_if(out, IsEmpty);
}

void ReadSingle(BinaryReader& reader, irs::TrackedVector<BoostSingle>& out) {
  StackDepth::Check();
  const auto header = ReadHeader(reader);

  switch (header.type) {
    case std::to_underlying(GeometryType::POINT): {
      out.emplace_back(ReadVertex(reader, header.vertex_size));
    } break;
    case std::to_underlying(GeometryType::LINESTRING): {
      BoostLinestring line;
      ReadRing(reader, header.vertex_size, line);
      out.emplace_back(std::move(line));
    } break;
    case std::to_underlying(GeometryType::POLYGON): {
      // WKB does not pin ring orientation, but the Boost model does, so every
      // ring is normalised on the way in.
      auto poly = ReadPolygon(reader, header.vertex_size);
      bg::correct(poly);
      out.emplace_back(std::move(poly));
    } break;
    case std::to_underlying(GeometryType::MULTIPOINT): {
      BoostMultiPoint multi;
      const auto part_count = reader.Read<uint32_t>();
      multi.reserve(part_count);
      for (uint32_t i = 0; i < part_count; i++) {
        const auto part = ReadHeader(reader);
        const auto vertex = ReadVertex(reader, part.vertex_size);
        if (!std::isnan(vertex.x()) || !std::isnan(vertex.y())) {
          multi.push_back(vertex);
        }
      }
      out.emplace_back(std::move(multi));
    } break;
    case std::to_underlying(GeometryType::MULTILINESTRING): {
      BoostMultiLinestring multi;
      const auto part_count = reader.Read<uint32_t>();
      multi.reserve(part_count);
      for (uint32_t i = 0; i < part_count; i++) {
        const auto part = ReadHeader(reader);
        ReadRing(reader, part.vertex_size, multi.emplace_back());
        if (multi.back().empty()) {
          multi.pop_back();
        }
      }
      out.emplace_back(std::move(multi));
    } break;
    case std::to_underlying(GeometryType::MULTIPOLYGON): {
      BoostMultiPolygon multi;
      const auto part_count = reader.Read<uint32_t>();
      multi.reserve(part_count);
      for (uint32_t i = 0; i < part_count; i++) {
        const auto part = ReadHeader(reader);
        multi.push_back(ReadPolygon(reader, part.vertex_size));
        if (multi.back().outer().empty()) {
          multi.pop_back();
        }
      }
      bg::correct(multi);
      out.emplace_back(std::move(multi));
    } break;
    case std::to_underlying(GeometryType::GEOMETRYCOLLECTION): {
      ReadCollectionParts(reader, out);
    } break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("Unsupported geometry type in GEOMETRY blob"));
  }
}

//----------------------------------------------------------------------------------------------------------------------
// Serialize
//----------------------------------------------------------------------------------------------------------------------
template<typename WRITER>
struct GeometryWriter {
  void Header(const GeometryType type) const {
    writer.Write(uint8_t{1});
    writer.Write(static_cast<uint32_t>(type));
  }

  template<typename RING>
  void Ring(const RING& ring) const {
    static_assert(sizeof(BoostPoint) == 2 * sizeof(double));
    writer.Write(static_cast<uint32_t>(ring.size()));
    writer.Copy(reinterpret_cast<const char*>(ring.data()),
                ring.size() * sizeof(BoostPoint));
  }

  template<typename PARTS>
  void Parts(const GeometryType type, const PARTS& parts) const {
    Header(type);
    writer.Write(static_cast<uint32_t>(parts.size()));
    for (const auto& part : parts) {
      (*this)(part);
    }
  }

  void operator()(const BoostPoint& point) const {
    Header(GeometryType::POINT);
    writer.Write(point);
  }
  void operator()(const BoostLinestring& line) const {
    Header(GeometryType::LINESTRING);
    Ring(line);
  }
  void operator()(const BoostPolygon& poly) const {
    Header(GeometryType::POLYGON);
    if (poly.outer().empty()) {
      writer.Write(uint32_t{0});
      return;
    }
    writer.Write(static_cast<uint32_t>(poly.inners().size() + 1));
    Ring(poly.outer());
    for (const auto& inner : poly.inners()) {
      Ring(inner);
    }
  }
  void operator()(const BoostMultiPoint& multi) const {
    Parts(GeometryType::MULTIPOINT, multi);
  }
  void operator()(const BoostMultiLinestring& multi) const {
    Parts(GeometryType::MULTILINESTRING, multi);
  }
  void operator()(const BoostMultiPolygon& multi) const {
    Parts(GeometryType::MULTIPOLYGON, multi);
  }
  void operator()(const BoostSingle& single) const {
    boost::variant2::visit(*this, single);
  }
  void operator()(const BoostGeometry& geom) const {
    if (geom.IsCollection()) {
      Parts(GeometryType::GEOMETRYCOLLECTION, geom.Parts());
    } else {
      (*this)(geom.Single());
    }
  }

  WRITER& writer;
};

}  // namespace

BoostGeometry BoostSerde::Deserialize(const char* buffer,
                                      const size_t buffer_size) {
  BinaryReader peek(buffer, buffer_size);
  const bool is_collection =
    ReadHeader(peek).type ==
    std::to_underlying(GeometryType::GEOMETRYCOLLECTION);

  BinaryReader reader(buffer, buffer_size);
  irs::TrackedVector<BoostSingle> parts;
  ReadSingle(reader, parts);

  if (is_collection) {
    return BoostGeometry(std::move(parts));
  }
  return BoostGeometry(std::move(parts.front()));
}

size_t BoostSerde::GetRequiredSize(const BoostGeometry& geom) {
  BinarySizer sizer;
  GeometryWriter{sizer}(geom);
  return sizer.Size();
}

void BoostSerde::Serialize(const BoostGeometry& geom, char* buffer,
                           const size_t buffer_size) {
  BinaryWriter writer(buffer, buffer_size);
  GeometryWriter{writer}(geom);
}

}  // namespace duckdb
