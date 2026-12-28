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

#include "iresearch/geo/boxes.hpp"

#include <algorithm>
#include <cmath>
#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/geo/geometry_rows.hpp"

namespace irs::geo {
namespace {

using duckdb::idx_t;

constexpr auto kInfinity = std::numeric_limits<double>::infinity();

struct Range {
  double min = kInfinity;
  double max = -kInfinity;
  bool nan = false;

  void Add(double value) noexcept {
    min = value < min ? value : min;
    max = value > max ? value : max;
    nan |= std::isnan(value);
  }

  void Add(const double* values, idx_t count) noexcept {
    const auto bounds = codecs::numeric::FloatBoundsOf<double>(values, count);
    min = std::min(min, bounds.lo);
    max = std::max(max, bounds.hi);
    nan |= bounds.nan;
  }

  bool Misses(const Range& other) const noexcept {
    return !nan && !other.nan && (min > other.max || max < other.min);
  }
};

struct Box {
  Range x;
  Range y;
  bool empty = true;

  bool Intersects(const Box& other) const noexcept {
    return !empty && !other.empty && !x.Misses(other.x) && !y.Misses(other.y);
  }
};

struct BoxSink {
  static constexpr idx_t kLongRun = 16;

  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    points = shape.type == duckdb::GeometryType::POINT ||
             shape.type == duckdb::GeometryType::MULTIPOINT;
  }

  void Part(const Vertices& vertices) noexcept {
    if (!points && vertices.size() >= kLongRun &&
        vertices.Stride() == sizeof(double)) {
      box.x.Add(vertices.Column(0), vertices.size());
      box.y.Add(vertices.Column(1), vertices.size());
      box.empty = false;
      return;
    }
    for (idx_t i = 0; i != vertices.size(); ++i) {
      if (points && vertices.IsEmpty(i)) {
        continue;
      }
      box.x.Add(vertices.X(i));
      box.y.Add(vertices.Y(i));
      box.empty = false;
    }
  }

  void End() noexcept {}

  Box box;
  bool points = false;
};

Box BoxOf(const GeometryRows& rows, idx_t row) {
  BoxSink sink;
  rows.Read(row, sink);
  return sink.box;
}

void PointsInBox(const ShapeArrays& points, const Box& box, idx_t count,
                 bool* result) {
  const auto* x = points.axes[0];
  const auto* y = points.axes[1];
  const auto x_min = box.x.nan ? -kInfinity : box.x.min;
  const auto x_max = box.x.nan ? kInfinity : box.x.max;
  const auto y_min = box.y.nan ? -kInfinity : box.y.min;
  const auto y_max = box.y.nan ? kInfinity : box.y.max;
  for (idx_t i = 0; i != count; ++i) {
    const bool misses =
      (x[i] > x_max) | (x[i] < x_min) | (y[i] > y_max) | (y[i] < y_min);
    result[i] = !misses & ((x[i] == x[i]) | (y[i] == y[i]));
  }
  for (const auto* axis : {points.axes[2], points.axes[3]}) {
    if (!axis) {
      continue;
    }
    for (idx_t i = 0; i != count; ++i) {
      result[i] |= std::isnan(x[i]) && std::isnan(y[i]) && !std::isnan(axis[i]);
    }
  }
}

}  // namespace

void BoxesIntersect(const duckdb::Vector& left, const duckdb::Vector& right,
                    idx_t count, duckdb::Vector& result) {
  const auto constant = [](const duckdb::Vector& rows) {
    return rows.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  };
  if (constant(left) && !constant(right)) {
    BoxesIntersect(right, left, count, result);
    return;
  }
  if (constant(right) && duckdb::ConstantVector::IsNull(right)) {
    duckdb::ConstantVector::SetNull(result, duckdb::count_t{count});
    return;
  }
  const bool all_constant = constant(left) && constant(right);
  const auto rows = all_constant ? idx_t{1} : count;
  const GeometryRows left_rows{left};
  const GeometryRows right_rows{right};
  std::optional<Box> right_box;
  if (constant(right)) {
    right_box = BoxOf(right_rows, 0);
  }
  result.SetVectorType(all_constant ? duckdb::VectorType::CONSTANT_VECTOR
                                    : duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutableUnsafe<bool>(result);
  auto& valid = result.BufferMutable().GetValidityMask();
  if (const auto* points = left_rows.Points();
      points && right_box && !right_box->empty) {
    PointsInBox(*points, *right_box, rows, out);
    if (points->rows.validity.CanHaveNull()) {
      for (idx_t row = 0; row != rows; ++row) {
        if (!points->rows.validity.RowIsValid(row)) {
          valid.SetInvalid(row);
        }
      }
    }
  } else {
    for (idx_t row = 0; row != rows; ++row) {
      if (!left_rows.IsValid(row) || (!right_box && !right_rows.IsValid(row))) {
        valid.SetInvalid(row);
        continue;
      }
      out[row] = BoxOf(left_rows, row)
                   .Intersects(right_box ? *right_box : BoxOf(right_rows, row));
    }
  }
  duckdb::FlatVector::SetSize(result, count);
}

}  // namespace irs::geo
