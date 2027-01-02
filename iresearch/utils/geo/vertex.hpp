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

#pragma once

#include <array>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

struct Vertex {
  static Vertex Of(const Point& point) noexcept {
    return {.at = {point.x, point.y}, .empty = false};
  }

  static Vertex Of(const Vertices& vertices, duckdb::idx_t at,
                   duckdb::VertexType axes) noexcept {
    Vertex vertex{.axes = axes, .empty = vertices.IsEmpty(at)};
    for (size_t axis = 0; axis != kAxes; ++axis) {
      vertex.at[axis] = vertices.Has(axis) ? vertices.At(axis, at) : 0;
    }
    return vertex;
  }

  Point Place() const noexcept { return {at[0], at[1]}; }

  std::array<double, kAxes> at{};
  duckdb::VertexType axes = duckdb::VertexType::XY;
  bool empty = true;
};

struct VertexSink {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    vertex.axes = shape.vertex;
  }

  void Part(const Vertices& vertices) noexcept {
    vertex = Vertex::Of(vertices, 0, vertex.axes);
  }

  void End() noexcept {}

  Vertex vertex;
};

inline Vertices VerticesOf(const Vertex& vertex) noexcept {
  const auto* at = duckdb::const_data_ptr_cast(vertex.at.data());
  constexpr auto kWidth = sizeof(double);
  return {
    {at, at + kWidth, at + 2 * kWidth, at + 3 * kWidth}, sizeof(vertex.at), 1};
}

}  // namespace irs::geo
