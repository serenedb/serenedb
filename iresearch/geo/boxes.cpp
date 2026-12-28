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
#include <array>
#include <cmath>
#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/geo/geometry_rows.hpp"
#include "iresearch/geo/sphere.hpp"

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

struct PlaneBox {
  Range x;
  Range y;
  bool empty = true;

  bool Intersects(const PlaneBox& other) const noexcept {
    return !empty && !other.empty && !x.Misses(other.x) && !y.Misses(other.y);
  }
};

struct PlaneBoxSink {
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

  PlaneBox box;
  bool points = false;
};

struct Plane {
  using Box = PlaneBox;

  static Box BoxOf(const GeometryRows& rows, idx_t row) {
    PlaneBoxSink sink;
    rows.Read(row, sink);
    return sink.box;
  }

  static void PointsInBox(const double* x, const double* y, const Box& box,
                          idx_t count, bool* result) {
    const auto x_min = box.x.nan ? -kInfinity : box.x.min;
    const auto x_max = box.x.nan ? kInfinity : box.x.max;
    const auto y_min = box.y.nan ? -kInfinity : box.y.min;
    const auto y_max = box.y.nan ? kInfinity : box.y.max;
    for (idx_t i = 0; i != count; ++i) {
      const bool misses =
        (x[i] > x_max) | (x[i] < x_min) | (y[i] > y_max) | (y[i] < y_min);
      result[i] = !misses & ((x[i] == x[i]) | (y[i] == y[i]));
    }
  }
};

struct Sphere {
  struct Box {
    bool Intersects(const Box& other) const noexcept {
      return !empty && !other.empty &&
             extent.IntersectsXY(other.extent, duckdb::GeometryModel::SPHERE);
    }

    duckdb::GeometryExtent extent;
    bool empty;
  };

  static Box BoxOf(const GeometryRows& rows, idx_t row) {
    SphereBox box;
    rows.Read(row, box);
    return {.extent = box.Extent(), .empty = box.VertexCount() == 0};
  }

  static void PointsInBox(const double* x, const double* y, const Box& box,
                          idx_t count, bool* result) {
    struct Span {
      double from;
      double to;
    };
    const auto longitudes = box.extent.GetLongitudes();
    const auto west = longitudes.west - kLongitudeSlack;
    const auto east = longitudes.east + kLongitudeSlack;
    const auto [first, second] = [&] -> std::array<Span, 2> {
      if (longitudes.west > longitudes.east) {
        return {Span{west, kInfinity}, Span{-kInfinity, east}};
      }
      return {Span{west, east}, west < kWestmost
                                  ? Span{west + kFullCircle, kInfinity}
                                  : Span{-kInfinity, east - kFullCircle}};
    }();
    const auto south = box.extent.y_min;
    const auto north = box.extent.y_max;
    for (idx_t i = 0; i != count; ++i) {
      const bool in_longitudes = ((x[i] >= first.from) & (x[i] <= first.to)) |
                                 ((x[i] >= second.from) & (x[i] <= second.to)) |
                                 (y[i] >= kPole) | (y[i] <= -kPole);
      const bool in_latitudes = (y[i] >= south) & (y[i] <= north);
      result[i] =
        (in_longitudes & in_latitudes) | ((x[i] != x[i]) != (y[i] != y[i]));
    }
  }
};

template<typename Model>
void Intersect(const duckdb::Vector& left, const duckdb::Vector& right,
               idx_t count, duckdb::Vector& result) {
  const auto constant = [](const duckdb::Vector& rows) {
    return rows.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  };
  if (constant(left) && !constant(right)) {
    Intersect<Model>(right, left, count, result);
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
  std::optional<typename Model::Box> right_box;
  if (constant(right)) {
    right_box = Model::BoxOf(right_rows, 0);
  }
  result.SetVectorType(all_constant ? duckdb::VectorType::CONSTANT_VECTOR
                                    : duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutableUnsafe<bool>(result);
  auto& valid = result.BufferMutable().GetValidityMask();
  if (const auto* points = left_rows.Points();
      points && right_box && !right_box->empty) {
    const auto* x = points->axes[0];
    const auto* y = points->axes[1];
    Model::PointsInBox(x, y, *right_box, rows, out);
    for (const auto* axis : {points->axes[2], points->axes[3]}) {
      for (idx_t i = 0; axis && i != rows; ++i) {
        out[i] |= std::isnan(x[i]) && std::isnan(y[i]) && !std::isnan(axis[i]);
      }
    }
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
      out[row] =
        Model::BoxOf(left_rows, row)
          .Intersects(right_box ? *right_box : Model::BoxOf(right_rows, row));
    }
  }
  duckdb::FlatVector::SetSize(result, count);
}

}  // namespace

void BoxesIntersect(const duckdb::Vector& left, const duckdb::Vector& right,
                    idx_t count, duckdb::Vector& result) {
  if (duckdb::ModelOf(left.GetType()) == duckdb::GeometryModel::SPHERE) {
    Intersect<Sphere>(left, right, count, result);
  } else {
    Intersect<Plane>(left, right, count, result);
  }
}

}  // namespace irs::geo
