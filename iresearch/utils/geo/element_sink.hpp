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

#include <cstdint>
#include <utility>

#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

template<typename OnElement>
class ElementSink {
 public:
  ElementSink(ShapeWriter* writer, PlaneShape& shape, OnElement on_element)
    : _writer{writer}, _shape{shape}, _on_element{std::move(on_element)} {}

  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    const duckdb::GeometryShape flat{shape.type, duckdb::HasZ(shape.vertex)
                                                   ? duckdb::VertexType::XYZ
                                                   : duckdb::VertexType::XY};
    if (shape.type == duckdb::GeometryType::GEOMETRYCOLLECTION) {
      if (_writer) {
        _writer->Begin(flat, parts);
      }
      return;
    }
    if (_open++ == 0) {
      _shape.Clear();
      _own = flat;
    }
    _shape.Begin(flat, parts);
  }

  void Part(const Vertices& vertices) { _shape.Part(vertices); }

  void End() {
    if (_open == 0) {
      if (_writer) {
        _writer->End();
      }
    } else if (--_open == 0) {
      _on_element(_own);
    }
  }

 private:
  ShapeWriter* _writer;
  PlaneShape& _shape;
  OnElement _on_element;
  duckdb::GeometryShape _own;
  uint32_t _open = 0;
};

}  // namespace irs::geo
