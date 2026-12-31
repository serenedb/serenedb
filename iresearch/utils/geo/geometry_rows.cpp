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

#include <algorithm>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/list.hpp"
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
                     .ys = arrays.axes[1],
                     .has_heights = duckdb::HasZ(arrays.layout.vertex)};
}

std::optional<GeometryRows::Spans> GeometryRows::Shapes::SpansOf(
  duckdb::idx_t count) const {
  if (!HaveSameAxes() || arrays.rows.sel->IsSet() ||
      arrays.rows.validity.CanHaveNull()) {
    return std::nullopt;
  }
  Spans spans;
  spans[0] = {0, count};
  for (uint8_t level = 0; level != arrays.layout.lists; ++level) {
    const auto [first, last] = spans[level];
    if (first == last) {
      spans[level + 1] = {0, 0};
      continue;
    }
    const auto* const entries = arrays.lists[level];
    const auto start = entries[first].offset;
    auto next = start;
    for (auto at = first; at != last; ++at) {
      if (entries[at].offset != next) {
        return std::nullopt;
      }
      next += entries[at].length;
    }
    spans[level + 1] = {start, next};
  }
  return spans;
}

std::optional<VertexColumns> GeometryRows::AllVertices(
  duckdb::idx_t count, ScratchVector<uint32_t>* ends) const {
  const auto spans = _rows ? _rows->SpansOf(count) : std::nullopt;
  if (!spans) {
    return std::nullopt;
  }
  const auto& arrays = _rows->arrays;
  if (ends) {
    ends->resize(count);
    absl::c_iota(*ends, 1U);
    for (uint8_t level = 0; level != arrays.layout.lists; ++level) {
      const auto first = (*spans)[level].first;
      const auto start = (*spans)[level + 1].first;
      const auto* const entries = arrays.lists[level];
      for (auto& end : *ends) {
        if (end != 0) {
          const auto& entry = entries[first + end - 1];
          end = static_cast<uint32_t>(entry.offset + entry.length - start);
        }
      }
    }
  }
  const auto [first, last] = (*spans)[arrays.layout.lists];
  VertexColumns columns{.axes = arrays.axes, .size = last - first};
  for (auto& axis : columns.axes) {
    axis = axis ? axis + first : nullptr;
  }
  return columns;
}

bool GeometryRows::MapVertices(
  duckdb::idx_t count, duckdb::Vector& result,
  absl::FunctionRef<Vertices(const Vertices&)> map) const {
  const auto spans = _rows ? _rows->SpansOf(count) : std::nullopt;
  if (!spans) {
    return false;
  }
  const auto& arrays = _rows->arrays;
  const auto axes = duckdb::GeometryAxes::Of(arrays.layout.vertex);
  const auto [first, last] = (*spans)[arrays.layout.lists];
  const auto size = last - first;
  std::array<duckdb::const_data_ptr_t, kAxes> from{};
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (HasAxis(arrays.layout.vertex, axis)) {
      SDB_ASSERT(arrays.axes[axis]);
      from[axis] = duckdb::const_data_ptr_cast(arrays.axes[axis] + first);
    }
  }
  const auto mapped = map(Vertices{from, sizeof(double), size});
  SDB_ASSERT(mapped.size() == size && mapped.Stride() == sizeof(double));
  std::vector<duckdb::Vector> nested;
  nested.reserve(kMostLists + 1);
  auto& vertices = nested.emplace_back(ShapeType(0, axes), size);
  duckdb::FlatVector::SetSize(vertices, size);
  size_t entry = 0;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (from[axis]) {
      auto& values = duckdb::StructVector::GetEntries(vertices)[entry++];
      absl::c_copy(std::span{mapped.Column(axis), size},
                   duckdb::FlatVector::GetDataMutable<double>(values));
    }
  }
  for (auto level = arrays.layout.lists; level-- != 0;) {
    const auto [begin, end] = (*spans)[level];
    const auto [start, stop] = (*spans)[level + 1];
    const auto& parts = nested.back();
    auto& lists = nested.emplace_back(
      ShapeType(static_cast<uint8_t>(arrays.layout.lists - level), axes),
      end - begin);
    duckdb::FlatVector::SetSize(lists, end - begin);
    auto* const entries =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
    for (auto at = begin; at != end; ++at) {
      const auto& [offset, length] = arrays.lists[level][at];
      entries[at - begin] = {offset - start, length};
    }
    duckdb::ListVector::GetChildMutable(lists).Reference(parts);
    duckdb::ListVector::SetListSize(lists, stop - start);
  }
  MakeShapes(duckdb::Vector::Ref(_rows->parts.kinds), std::move(nested.back()),
             count, result);
  return true;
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

uint64_t GeometryRows::CountVertices(duckdb::idx_t count) const {
  uint64_t vertices = 0;
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (!_rows || !_rows->HasShape(row)) {
      const auto blob = _blobs[row];
      vertices += blob.IsValid() ? VerticesIn(blob.GetValueUnsafe()) : 0;
      continue;
    }
    const auto& arrays = _rows->arrays;
    const auto place = _rows->PlaceOf(row);
    Span span{place, place + 1};
    for (uint8_t level = 0;
         level != arrays.layout.lists && span.first != span.last; ++level) {
      const auto& first = arrays.lists[level][span.first];
      const auto& last = arrays.lists[level][span.last - 1];
      span = {first.offset, last.offset + last.length};
    }
    vertices += span.last - span.first;
  }
  return vertices;
}

RowsByShape::RowsByShape(const GeometryRows& left, const GeometryRows& right,
                         duckdb::idx_t count) {
  constexpr uint64_t kFewVertices = 16;
  if (count < 2 || count > kRow) {
    return;
  }
  const auto of_left = left.CountVertices(count);
  const auto of_right = right.CountVertices(count);
  if (std::max(of_left, of_right) < kFewVertices * count) {
    return;
  }
  const auto& larger = of_left > of_right ? left : right;
  _places.resize(count);
  for (duckdb::idx_t row = 0; row != count; ++row) {
    const auto place = larger.IsValid(row) ? larger.PlaceOf(row) : 0;
    _places[row] = place << kRowBits | row;
  }
  ordering::UnstableSort(std::span{_places});
}

}  // namespace irs::geo
