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

#include "iresearch/types/value.hpp"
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

std::optional<duckdb::Vector> GeometryRows::Shapes::UnwrapPoints(
  const duckdb::LogicalType& type) const {
  const auto count = parts.shapes.size();
  std::optional<uint8_t> kind;
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (!HasShape(row)) {
      continue;
    }
    const auto own = codes[kinds.sel->get_index(row)];
    if (kind.value_or(own) != own ||
        duckdb::GeometryShape::Of(own).type != duckdb::GeometryType::POINT) {
      return std::nullopt;
    }
    kind = own;
  }
  if (!kind || parts.HasOthers()) {
    return std::nullopt;
  }
  ScratchVector<duckdb::idx_t> places(count);
  duckdb::ValidityMask valid{count};
  for (duckdb::idx_t row = 0; row != count; ++row) {
    const bool has_shape = HasShape(row);
    places[row] = has_shape ? arrays.Unwrap(PlaceOf(row), 0) : 0;
    if (!has_shape) {
      valid.SetInvalid(row);
    }
  }
  const auto vertex = duckdb::GeometryShape::Of(*kind).vertex;
  auto axes = duckdb::GeometryAxes::None();
  std::vector<duckdb::Vector> values;
  values.reserve(kAxes);
  for (size_t axis = 0; axis != kAxes; ++axis) {
    const auto* const from = arrays.axes[axis];
    if (!from || !HasAxis(vertex, axis)) {
      continue;
    }
    axes |= duckdb::GeometryAxes::Of(axis);
    auto& own = values.emplace_back(duckdb::LogicalType::DOUBLE, count);
    auto* const to = duckdb::FlatVector::GetDataMutable<double>(own);
    for (duckdb::idx_t row = 0; row != count; ++row) {
      to[row] = from[places[row]];
    }
    duckdb::FlatVector::SetValidity(own, valid);
    duckdb::FlatVector::SetSize(own, count);
  }
  duckdb::Vector points{type, nullptr};
  MakeShapes(
    duckdb::Vector{duckdb::Value::UTINYINT(*kind), duckdb::count_t{count}},
    StructOfAxes(axes, std::move(values), std::move(valid), count), count,
    points);
  return points;
}

const GeometryRows::Shapes* GeometryRows::OnlyPoints() const {
  if (!_rows) {
    return nullptr;
  }
  if (_rows->arrays.layout.lists == 0 && _rows->HaveSameAxes()) {
    return &*_rows;
  }
  if (!_looked_for_points) {
    _looked_for_points = true;
    if (const auto points = _rows->UnwrapPoints(
          duckdb::LogicalType{_on_globe ? duckdb::LogicalTypeId::GEOGRAPHY
                                        : duckdb::LogicalTypeId::GEOMETRY})) {
      _points.emplace(*points);
    }
  }
  return _points ? &*_points : nullptr;
}

const ShapeArrays* GeometryRows::Points() const {
  const auto* const points = OnlyPoints();
  return points ? &points->arrays : nullptr;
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
  absl::FunctionRef<std::optional<VertexMap>(duckdb::GeometryShape)> plan,
  absl::FunctionRef<void(const VertexColumns&, const AxisValues&)> change)
  const {
  const auto spans = _rows ? _rows->SpansOf(count) : std::nullopt;
  if (!spans) {
    return false;
  }
  const auto& arrays = _rows->arrays;
  const auto only = OnlyShape();
  const auto planned = plan(
    {only ? only->type : duckdb::GeometryType::INVALID, arrays.layout.vertex});
  if (!planned) {
    return false;
  }
  const auto& map = *planned;
  const auto lists = arrays.layout.lists;
  std::vector<const duckdb::Vector*> levels{&_rows->parts.shapes};
  for (uint8_t level = 0; level != lists; ++level) {
    levels.push_back(&duckdb::ListVector::GetChild(*levels.back()));
  }
  const auto& own = duckdb::StructVector::GetEntries(*levels.back());
  const auto entry_of = [&](size_t axis) {
    size_t entry = 0;
    for (size_t before = 0; before != axis; ++before) {
      entry += arrays.axes[before] != nullptr;
    }
    return entry;
  };

  const auto [first, last] = (*spans)[lists];
  const auto size = last - first;
  const auto axes = duckdb::GeometryAxes::Of(map.axes);
  VertexColumns from{.axes = {}, .size = size};
  AxisValues to{};
  std::vector<duckdb::Vector> values;
  values.reserve(kAxes);
  for (size_t axis = 0; axis != kAxes; ++axis) {
    const auto* const source = arrays.axes[map.order[axis]];
    from.axes[axis] = source ? source + first : nullptr;
    if (!axes.Has(axis)) {
      continue;
    }
    if (map.changed.Has(axis)) {
      auto& changed = values.emplace_back(duckdb::LogicalType::DOUBLE, size);
      duckdb::FlatVector::SetSize(changed, size);
      to[axis] = duckdb::FlatVector::GetDataMutableUnsafe<double>(changed);
    } else {
      SDB_ASSERT(source);
      const auto& same = own[entry_of(map.order[axis])];
      values.push_back(size == same.size() ? duckdb::Vector::Ref(same)
                                           : duckdb::Vector{same, first, last});
    }
  }
  if (map.changed != duckdb::GeometryAxes::None()) {
    change(from, to);
  }

  std::optional mapped{
    StructOfAxes(axes, std::move(values), duckdb::ValidityMask{size}, size)};
  for (auto level = lists; level-- != 0;) {
    const auto [begin, end] = (*spans)[level];
    const auto start = (*spans)[level + 1].first;
    if (start == 0 && begin == 0 && end == levels[level]->size()) {
      mapped.emplace(ListsOver(*levels[level], *mapped));
      continue;
    }
    duckdb::Vector own_lists{
      ShapeType(static_cast<uint8_t>(lists - level), axes), end - begin};
    duckdb::FlatVector::SetSize(own_lists, end - begin);
    auto* const entries =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(own_lists);
    for (auto at = begin; at != end; ++at) {
      const auto& [offset, length] = arrays.lists[level][at];
      entries[at - begin] = {offset - start, length};
    }
    duckdb::ListVector::GetChildMutable(own_lists).Reference(*mapped);
    mapped.emplace(std::move(own_lists));
  }
  MakeShapes(_rows->KindsWith(map.axes, count), *std::move(mapped), count,
             result);
  return true;
}

duckdb::Vector GeometryRows::Shapes::KindsWith(duckdb::VertexType axes,
                                               duckdb::idx_t count) const {
  const auto code_of = [&](uint8_t code) {
    return duckdb::GeometryShape{duckdb::GeometryShape::Of(code).type, axes}
      .Code();
  };
  if (axes == arrays.layout.vertex) {
    return duckdb::Vector::Ref(parts.kinds);
  }
  if (parts.kinds.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    return duckdb::Vector{duckdb::Value::UTINYINT(code_of(codes[0])),
                          duckdb::count_t{count}};
  }
  duckdb::Vector own{duckdb::LogicalType::UTINYINT, count};
  duckdb::FlatVector::SetSize(own, count);
  auto* const to = duckdb::FlatVector::GetDataMutableUnsafe<uint8_t>(own);
  for (duckdb::idx_t row = 0; row != count; ++row) {
    to[row] = code_of(codes[kinds.sel->get_index(row)]);
  }
  return own;
}

const duckdb::Vector* GeometryRows::PointAxis(size_t axis) const {
  const auto* const points = OnlyPoints();
  if (!points || !points->arrays.axes[axis]) {
    return nullptr;
  }
  size_t entry = 0;
  for (size_t before = 0; before != axis; ++before) {
    entry += points->arrays.axes[before] != nullptr;
  }
  return &duckdb::StructVector::GetEntries(points->parts.shapes)[entry];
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
