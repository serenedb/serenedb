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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

struct Range {
  static constexpr auto kInfinity = std::numeric_limits<double>::infinity();

  bool IsEmpty() const noexcept { return min > max; }
  bool HasNoValue() const noexcept { return IsEmpty() && !nan; }

  void Add(double value) noexcept {
    min = value < min ? value : min;
    max = value > max ? value : max;
    nan |= std::isnan(value);
  }

  void Add(const double* values, duckdb::idx_t count) noexcept {
    const auto bounds = codecs::numeric::FloatBoundsOf<double>(values, count);
    Add(Range{bounds.lo, bounds.hi, bounds.nan});
  }

  void Add(const Vertices& vertices, size_t axis) noexcept {
    if (vertices.Stride() == sizeof(double)) {
      Add(vertices.Column(axis), vertices.size());
      return;
    }
    auto found = *this;
    for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
      found.Add(vertices.At(axis, at));
    }
    *this = found;
  }

  void Add(const Range& other) noexcept {
    min = std::min(min, other.min);
    max = std::max(max, other.max);
    nan |= other.nan;
  }

  bool Misses(const Range& other) const noexcept {
    return !nan && !other.nan && (min > other.max || max < other.min);
  }

  double min = kInfinity;
  double max = -kInfinity;
  bool nan = false;
};

template<size_t Axes>
struct RangesSink {
  void Begin(duckdb::GeometryShape shape, uint32_t parts) noexcept {
    vertex = shape.vertex;
    points = shape.type == duckdb::GeometryType::POINT ||
             shape.type == duckdb::GeometryType::MULTIPOINT;
    has_empty_part |= parts == 0;
  }

  void Part(const Vertices& vertices) noexcept {
    const auto count = vertices.size();
    size += count;
    if (!points) {
      for (size_t axis = 0; axis != Axes; ++axis) {
        if (vertices.Has(axis)) {
          ranges[axis].Add(vertices, axis);
        }
      }
      empty &= count == 0;
      has_empty_part |= count == 0;
      return;
    }
    auto found = ranges;
    for (duckdb::idx_t at = 0; at != count; ++at) {
      if (vertices.IsEmpty(at)) {
        has_empty_part = true;
        continue;
      }
      for (size_t axis = 0; axis != Axes; ++axis) {
        if (vertices.Has(axis)) {
          found[axis].Add(vertices.At(axis, at));
        }
      }
      empty = false;
    }
    ranges = found;
  }

  void End() noexcept {}

  std::array<Range, Axes> ranges;
  size_t size = 0;
  duckdb::VertexType vertex = duckdb::VertexType::XY;
  bool points = false;
  bool empty = true;
  bool has_empty_part = false;
};

template<size_t Axes>
RangesSink<Axes> RangesOf(const GeometryRow& row) {
  RangesSink<Axes> sink;
  row.Read(sink);
  return sink;
}

template<size_t Axes>
class Argument<RangesSink<Axes>> {
 public:
  explicit Argument(const duckdb::Vector& vector) : _rows{vector} {
    if (vector.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
      if (_rows.IsValid(0)) {
        _constant = RangesOf<Axes>({_rows, 0});
      }
      return;
    }
    const auto only = _rows.OnlyShape();
    if (only && only->type != duckdb::GeometryType::POINT &&
        only->type != duckdb::GeometryType::MULTIPOINT) {
      _vertices = _rows.AllVertices(vector.size(), &_ends);
      _vertex = only->vertex;
    }
  }

  const GeometryRows& Rows() const noexcept { return _rows; }

  bool IsValid(duckdb::idx_t row) const {
    return _constant || _vertices || _rows.IsValid(row);
  }

  RangesSink<Axes> operator[](duckdb::idx_t row) const {
    if (_constant) {
      return *_constant;
    }
    if (!_vertices) {
      return RangesOf<Axes>({_rows, row});
    }
    const auto first = row == 0 ? 0 : _ends[row - 1];
    const auto size = _ends[row] - first;
    RangesSink<Axes> sink;
    sink.size = size;
    sink.vertex = _vertex;
    sink.empty = size == 0;
    for (size_t axis = 0; axis != Axes; ++axis) {
      if (const auto* const values = _vertices->axes[axis]) {
        sink.ranges[axis].Add(values + first, size);
      }
    }
    return sink;
  }

 private:
  GeometryRows _rows;
  ScratchVector<uint32_t> _ends;
  std::optional<VertexColumns> _vertices;
  std::optional<RangesSink<Axes>> _constant;
  duckdb::VertexType _vertex = duckdb::VertexType::XY;
};

template<size_t Axes>
struct BoxRow {
  bool operator==(const BoxRow&) const = default;

  bool IsEmpty() const noexcept { return !(low[0] <= high[0]); }

  std::array<double, Axes> low;
  std::array<double, Axes> high;
};

using Box2d = BoxRow<2>;
using Box3d = BoxRow<3>;

template<size_t Axes>
std::optional<BoxRow<Axes>> BoxOf(const RangesSink<Axes>& sink) noexcept {
  if (sink.ranges[0].HasNoValue()) {
    return std::nullopt;
  }
  BoxRow<Axes> box;
  for (size_t axis = 0; axis != Axes; ++axis) {
    const auto& range = sink.ranges[axis];
    const auto other = range.nan ? std::numeric_limits<double>::quiet_NaN() : 0;
    box.low[axis] = range.IsEmpty() ? other : range.min;
    box.high[axis] = range.IsEmpty() ? other : range.max;
  }
  return box;
}

template<size_t Axes>
class Argument<BoxRow<Axes>> {
 public:
  explicit Argument(const duckdb::Vector& vector) {
    duckdb::Vector::RecursiveToUnifiedFormat(vector, _format);
  }

  bool IsValid(duckdb::idx_t row) const {
    return _format.unified.validity.RowIsValid(
      _format.unified.sel->get_index(row));
  }

  BoxRow<Axes> operator[](duckdb::idx_t row) const {
    const auto at = _format.unified.sel->get_index(row);
    BoxRow<Axes> box;
    for (size_t axis = 0; axis != Axes; ++axis) {
      box.low[axis] = ValueAt(axis, at);
      box.high[axis] = ValueAt(Axes + axis, at);
    }
    return box;
  }

 private:
  double ValueAt(size_t field, duckdb::idx_t at) const {
    const auto& child = _format.children[field].unified;
    return duckdb::UnifiedVectorFormat::GetData<double>(
      child)[child.sel->get_index(at)];
  }

  duckdb::RecursiveUnifiedVectorFormat _format;
};

template<size_t Axes>
class ResultColumn<BoxRow<Axes>> {
 public:
  ResultColumn(duckdb::Vector& result, duckdb::VectorType type, duckdb::idx_t)
    : _result{OfType(type, result)} {
    auto& entries = duckdb::StructVector::GetEntries(result);
    for (size_t field = 0; field != _fields.size(); ++field) {
      _fields[field] =
        duckdb::FlatVector::GetDataMutableUnsafe<double>(entries[field]);
    }
  }

  void Set(duckdb::idx_t row, const BoxRow<Axes>& box) noexcept {
    for (size_t axis = 0; axis != Axes; ++axis) {
      _fields[axis][row] = box.low[axis];
      _fields[Axes + axis][row] = box.high[axis];
    }
  }

  void SetNull(duckdb::idx_t row) {
    _result.BufferMutable().GetValidityMask().SetInvalid(row);
    for (auto& entry : duckdb::StructVector::GetEntries(_result)) {
      entry.BufferMutable().GetValidityMask().SetInvalid(row);
    }
  }

  void Finish(duckdb::idx_t count) {
    duckdb::FlatVector::SetSize(_result, count);
  }

 private:
  duckdb::Vector& _result;
  std::array<double*, 2 * Axes> _fields;
};

}  // namespace irs::geo
