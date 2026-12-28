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

#pragma once

#include <cstddef>
#include <cstdint>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_type.hpp"
#include "server/function/spatial/geometry/bbox.hpp"

namespace sgl {

class geometry;
class prepared_geometry;

}  // namespace sgl
namespace duckdb {

class ArenaAllocator;
class Value;

// todo:
struct Serde {
  static size_t GetRequiredSize(const sgl::geometry& geom);
  static void Serialize(const sgl::geometry& geom, char* buffer,
                        size_t buffer_size);
  static void Deserialize(sgl::geometry& result, ArenaAllocator& arena,
                          const char* buffer, size_t buffer_size);
  static void DeserializePrepared(sgl::prepared_geometry& result,
                                  ArenaAllocator& arena, const char* buffer,
                                  size_t buffer_size);

  static uint32_t TryGetBounds(const string_t& blob, Box2D<float>& bbox,
                               NanOrdinate nan_ordinate);
};

}  // namespace duckdb
