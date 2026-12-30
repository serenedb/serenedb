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

#include "iresearch/utils/geo/geometry_rows.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs::geo {

GeometryRows::Shapes::Shapes(const duckdb::Vector& rows)
  : parts{duckdb::ShreddedVector::GetData(rows)}, arrays{parts.shapes} {
  parts.kinds.ToUnifiedFormat(kinds);
  codes = duckdb::UnifiedVectorFormat::GetData<uint8_t>(kinds);
}

bool GeometryRows::Shapes::HaveSameAxes() const {
  return !parts.HasOthers() &&
         (arrays.layout.vertex == duckdb::VertexType::XY ||
          parts.kinds.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR);
}

std::optional<duckdb::GeometryShape> GeometryRows::OnlyShape() const {
  if (!_rows || _rows->parts.HasOthers() ||
      _rows->parts.kinds.GetVectorType() !=
        duckdb::VectorType::CONSTANT_VECTOR) {
    return std::nullopt;
  }
  return duckdb::GeometryShape::Of(_rows->codes[0]);
}

const ShapeArrays* GeometryRows::Points() const {
  return _rows && _rows->arrays.layout.lists == 0 && _rows->HaveSameAxes()
           ? &_rows->arrays
           : nullptr;
}

std::optional<LineColumns> GeometryRows::Lines() const {
  using enum duckdb::GeometryType;
  const auto only = OnlyShape();
  if (!only) {
    return std::nullopt;
  }
  const auto& arrays = _rows->arrays;
  const auto type = only->type;
  const bool has_lines = type == POLYGON || type == MULTILINESTRING;
  if ((type != LINESTRING && !has_lines) ||
      arrays.layout.lists != (has_lines ? 2 : 1)) {
    return std::nullopt;
  }
  return LineColumns{.rows = arrays.rows,
                     .type = type,
                     .parts = arrays.lists[0],
                     .lines = has_lines ? arrays.lists[1] : nullptr,
                     .xs = arrays.axes[0],
                     .ys = arrays.axes[1]};
}

std::optional<VertexColumns> GeometryRows::AllVertices(
  duckdb::idx_t count, ScratchVector<uint32_t>* ends) const {
  if (!_rows || !_rows->HaveSameAxes()) {
    return std::nullopt;
  }
  const auto& arrays = _rows->arrays;
  if (arrays.rows.sel->IsSet() || arrays.rows.validity.CanHaveNull()) {
    return std::nullopt;
  }
  if (ends) {
    ends->resize(count);
    absl::c_iota(*ends, 1U);
  }
  duckdb::idx_t first = 0;
  auto last = count;
  for (uint8_t level = 0; level != arrays.layout.lists && first != last;
       ++level) {
    const auto* entries = arrays.lists[level];
    const auto start = entries[first].offset;
    auto next = start;
    for (auto at = first; at != last; ++at) {
      if (entries[at].offset != next) {
        return std::nullopt;
      }
      next += entries[at].length;
    }
    if (ends) {
      for (auto& end : *ends) {
        if (end != 0) {
          const auto& entry = entries[first + end - 1];
          end = static_cast<uint32_t>(entry.offset + entry.length - start);
        }
      }
    }
    first = start;
    last = next;
  }
  VertexColumns columns{.axes = arrays.axes, .size = last - first};
  for (auto& axis : columns.axes) {
    axis = axis ? axis + first : nullptr;
  }
  return columns;
}

const duckdb::Vector* GeometryRows::PointAxis(size_t axis) const {
  const auto* points = Points();
  if (!points || !points->axes[axis]) {
    return nullptr;
  }
  size_t entry = 0;
  for (size_t before = 0; before != axis; ++before) {
    entry += points->axes[before] != nullptr;
  }
  return &duckdb::StructVector::GetEntries(_rows->parts.shapes)[entry];
}

}  // namespace irs::geo
