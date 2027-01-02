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

#include "iresearch/utils/geo/shape_filter.hpp"

#include <cstdint>

#include "iresearch/utils/system/stack_depth.hpp"

namespace irs::geo {

void ShapeFilter::Write(ShapeWriter& writer,
                        std::optional<duckdb::VertexType> axes) const {
  using enum duckdb::GeometryType;
  const auto vertices = _vertices.View();
  size_t node = 0;
  size_t run = 0;
  duckdb::idx_t first = 0;
  const auto write = [&](auto&& self) -> void {
    duckdb::StackDepth::Check();
    const auto& own = _nodes[node++];
    const duckdb::GeometryShape shape{own.shape.type,
                                      axes.value_or(own.shape.vertex)};
    if (own.parts == 0) {
      if (own.runs != 0) {
        run += own.runs;
        first = _ends[run - 1];
      }
      writer.Empty(shape);
      return;
    }
    writer.Begin(shape, own.parts);
    if (shape.type == GEOMETRYCOLLECTION || shape.type == MULTIPOLYGON) {
      for (uint32_t part = 0; part != own.parts; ++part) {
        self(self);
      }
    } else {
      for (uint32_t part = 0; part != own.runs; ++part) {
        const auto end = _ends[run++];
        writer.Part(Slice(vertices, first, end - first));
        first = end;
      }
    }
    writer.End();
  };
  write(write);
}

}  // namespace irs::geo
