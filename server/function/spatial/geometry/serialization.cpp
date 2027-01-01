////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/function/spatial/geometry/serialization.hpp"

#include <absl/container/inlined_vector.h>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "server/function/spatial/geometry/allocator.hpp"
#include "server/function/spatial/geometry/vertices.hpp"
#include "server/function/spatial/util/binary_reader.hpp"
#include "server/function/spatial/util/binary_writer.hpp"
#include "server/function/spatial/util/math.hpp"

namespace duckdb {
namespace {

template<typename WRITER>
void WriteVertices(WRITER& writer, const sgl::geometry& line) {
  const auto count = line.get_vertex_count();
  writer.Write(static_cast<uint32_t>(count));
  writer.Copy(line.get_vertex_array(), line.get_vertex_width() * count);
}

template<typename WRITER>
void WriteGeometry(WRITER& writer, const sgl::geometry& geom) {
  sgl::visit_parts(geom, [&](const sgl::geometry& part) {
    writer.Write(uint8_t{1});
    writer.Write(static_cast<uint32_t>(part.get_type()) + part.has_z() * 1000 +
                 part.has_m() * 2000);
    switch (part.get_type()) {
      case sgl::geometry_type::POINT: {
        constexpr auto nan = std::numeric_limits<double>::quiet_NaN();
        constexpr sgl::vertex_xyzm empty{nan, nan, nan, nan};
        writer.Copy(part.is_empty() ? reinterpret_cast<const char*>(&empty)
                                    : part.get_vertex_array(),
                    part.get_vertex_width());
        return false;
      }
      case sgl::geometry_type::LINESTRING:
        WriteVertices(writer, part);
        return false;
      case sgl::geometry_type::POLYGON:
        writer.Write(static_cast<uint32_t>(part.get_part_count()));
        sgl::visit_vertex_arrays(part, [&](const sgl::geometry& ring) {
          WriteVertices(writer, ring);
        });
        return false;
      case sgl::geometry_type::MULTI_POINT:
      case sgl::geometry_type::MULTI_LINESTRING:
      case sgl::geometry_type::MULTI_POLYGON:
      case sgl::geometry_type::GEOMETRY_COLLECTION:
        writer.Write(static_cast<uint32_t>(part.get_part_count()));
        return true;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Cannot serialize geometry of type ",
                                static_cast<int>(part.get_type())));
    }
  });
}

}  // namespace

size_t Serde::GetRequiredSize(const sgl::geometry& geom) {
  BinarySizer sizer;
  WriteGeometry(sizer, geom);
  return sizer.Size();
}

void Serde::Serialize(const sgl::geometry& geom, char* buffer,
                      size_t buffer_size) {
  BinaryWriter writer(buffer, buffer_size);
  WriteGeometry(writer, geom);
}

template<typename GEOM_TYPE = sgl::geometry>
void Prepare(GEOM_TYPE& type, ArenaAllocator& allocator) {}

// Specialize for prepared_geometry
template<>
void Prepare<sgl::prepared_geometry>(sgl::prepared_geometry& type,
                                     ArenaAllocator& allocator) {
  GeometryAllocator alloc(allocator);
  type.build(alloc);
  type.set_prepared(true);
}

template<typename GEOM_TYPE = sgl::geometry>
static void DeserializeInternal(GEOM_TYPE& result, ArenaAllocator& arena,
                                const char* buffer, size_t buffer_size) {
  if (buffer_size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("Unexpected end of binary data at position 0"));
  }
  BinaryReader reader(buffer, buffer_size);

  absl::InlinedVector<uint32_t, 32> stack;

  sgl::geometry* geom = &result;

  while (true) {
    const auto le = reader.Read<uint8_t>() == 1;
    if (!le) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("Only little-endian WKB is supported"));
    }
    const WKBTypeCode type_code(reader.Read<uint32_t>());
    const auto type = static_cast<sgl::geometry_type>(type_code.type_id);
    const auto has_z = HasZ(type_code.GetVertexType());
    const auto has_m = HasM(type_code.GetVertexType());

    geom->set_type(type);
    geom->set_z(has_z);
    geom->set_m(has_m);

    const auto vert_width = geom->get_vertex_width();
    switch (type) {
      case sgl::geometry_type::POINT: {
        constexpr auto nan = std::numeric_limits<double>::quiet_NaN();
        const auto vert_array = reader.Reserve(vert_width);
        auto vert_empty = sgl::vertex_xyzm{nan, nan, nan, nan};
        memcpy(&vert_empty, vert_array, vert_width);
        if (vert_empty.all_nan()) {
          geom->set_vertex_array(nullptr, 0);
        } else {
          geom->set_vertex_array(vert_array, 1);
        }
      } break;
      case sgl::geometry_type::LINESTRING: {
        const auto vert_count = reader.Read<uint32_t>();
        const auto vert_array = reader.Reserve(vert_count * vert_width);
        geom->set_vertex_array(vert_array, vert_count);
      } break;
      case sgl::geometry_type::POLYGON: {
        const auto ring_count = reader.Read<uint32_t>();
        if (ring_count == 0) {
          break;
        }
        for (uint32_t i = 0; i < ring_count; i++) {
          auto ring_mem = arena.AllocateAligned(sizeof(GEOM_TYPE));
          const auto ring = new (ring_mem)
            GEOM_TYPE(sgl::geometry_type::LINESTRING, has_z, has_m);

          const auto vert_count = reader.Read<uint32_t>();
          const auto vert_array =
            reader.Reserve(vert_count * ring->get_vertex_width());
          ring->set_vertex_array(vert_array, vert_count);

          Prepare(*ring, arena);

          geom->append_part(ring);
        }
      } break;
      case sgl::geometry_type::MULTI_POINT:
      case sgl::geometry_type::MULTI_LINESTRING:
      case sgl::geometry_type::MULTI_POLYGON:
      case sgl::geometry_type::GEOMETRY_COLLECTION: {
        const auto part_count = reader.Read<uint32_t>();
        if (part_count == 0) {
          break;
        }

        stack.push_back(part_count);

        // Make a new part
        const auto part_mem = arena.AllocateAligned(sizeof(GEOM_TYPE));
        const auto part_ptr =
          new (part_mem) GEOM_TYPE(sgl::geometry_type::INVALID, has_z, has_m);

        geom->append_part(part_ptr);
        geom = part_ptr;

        // Continue to next iteration
        continue;
      }
      default: {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                        ERR_MSG("Cannot deserialize geometry of type ",
                                static_cast<int>(type)));
      }
    }

    // Inner loop
    while (true) {
      const auto parent = geom->get_parent();

      if (stack.empty()) {
        return;
      }

      if (--stack.back() > 0) {
        const auto part_mem = arena.AllocateAligned(sizeof(GEOM_TYPE));
        const auto part_ptr =
          new (part_mem) GEOM_TYPE(sgl::geometry_type::INVALID, has_z, has_m);

        parent->append_part(part_ptr);

        geom = part_ptr;
        break;
      }

      geom = parent;
      stack.pop_back();
    }
  }
}

void Serde::Deserialize(sgl::geometry& result, ArenaAllocator& arena,
                        const char* buffer, size_t buffer_size) {
  DeserializeInternal<sgl::geometry>(result, arena, buffer, buffer_size);
}

void Serde::DeserializePrepared(sgl::prepared_geometry& result,
                                ArenaAllocator& arena, const char* buffer,
                                size_t buffer_size) {
  DeserializeInternal<sgl::prepared_geometry>(result, arena, buffer,
                                              buffer_size);
}

uint32_t Serde::TryGetBounds(const string_t& blob, Box2D<float>& bbox,
                             NanOrdinate nan_ordinate) {
  GeometryExtent extent = GeometryExtent::Empty();
  const auto count = Geometry::GetExtent(blob, extent, nan_ordinate);
  if (count == 0) {
    return 0;
  }
  bbox.min.x = MathUtil::DoubleToFloatDown(extent.x_min);
  bbox.min.y = MathUtil::DoubleToFloatDown(extent.y_min);
  bbox.max.x = MathUtil::DoubleToFloatUp(extent.x_max);
  bbox.max.y = MathUtil::DoubleToFloatUp(extent.y_max);
  return count;
}

}  // namespace duckdb
