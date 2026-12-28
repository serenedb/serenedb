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

const ShapeArrays* GeometryRows::Points() const {
  if (!_rows || _rows->arrays.layout.lists != 0 || _rows->parts.HasOthers()) {
    return nullptr;
  }
  const bool same_axes =
    _rows->arrays.layout.vertex == duckdb::VertexType::XY ||
    _rows->parts.kinds.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  return same_axes ? &_rows->arrays : nullptr;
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
