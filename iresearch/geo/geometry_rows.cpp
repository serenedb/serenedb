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

#include "iresearch/geo/geometry_rows.hpp"

#include <iresearch/common/vector/shredded_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>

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

const ShapeArrays* GeometryRows::Points() const {
  return _rows && _rows->arrays.layout.lists == 0 && _rows->HaveSameAxes()
           ? &_rows->arrays
           : nullptr;
}

std::optional<VertexColumns> GeometryRows::AllVertices(
  duckdb::idx_t count) const {
  if (!_rows || !_rows->HaveSameAxes()) {
    return std::nullopt;
  }
  const auto& arrays = _rows->arrays;
  if (arrays.rows.sel->IsSet() || arrays.rows.validity.CanHaveNull()) {
    return std::nullopt;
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
