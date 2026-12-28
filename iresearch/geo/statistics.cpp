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

#include "iresearch/geo/statistics.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/storage/statistics/geometry_stats.hpp>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/geo/sphere.hpp"

namespace irs::geo {
namespace {

using duckdb::GeometryShape;
using duckdb::idx_t;

struct Bounds {
  double min = duckdb::GeometryExtent::EMPTY_MIN;
  double max = duckdb::GeometryExtent::EMPTY_MAX;
  bool nan = false;
};

Bounds BoundsOf(const double* values, const duckdb::ValidityMask& valid,
                idx_t count) {
  if (valid.CheckAllValid(count)) {
    const auto bounds = codecs::numeric::FloatBoundsOf<double>(values, count);
    return {.min = bounds.lo, .max = bounds.hi, .nan = bounds.nan};
  }
  Bounds bounds;
  for (idx_t row = 0; row != count; ++row) {
    if (valid.RowIsValid(row)) {
      bounds.min = std::min(bounds.min, values[row]);
      bounds.max = std::max(bounds.max, values[row]);
      bounds.nan |= std::isnan(values[row]);
    }
  }
  return bounds;
}

GeometryShape FirstShape(uint32_t codes) noexcept {
  return GeometryShape::Of(static_cast<uint8_t>(std::countr_zero(codes)));
}

Longitudes LongitudesOf(const double* x, const duckdb::ValidityMask& valid,
                        idx_t count) {
  Bounds west;
  Bounds east;
  for (idx_t row = 0; row != count; ++row) {
    if (valid.RowIsValid(row)) {
      auto& half = x[row] < 0 ? west : east;
      half.min = std::min(half.min, x[row]);
      half.max = std::max(half.max, x[row]);
    }
  }
  return Longitudes{west.min, west.max}.Merged({east.min, east.max});
}

bool AddOnSphere(const ShapeArrays& arrays, const duckdb::ValidityMask& valid,
                 idx_t elements, idx_t lines, const Bounds& x, const Bounds& y,
                 duckdb::GeometryExtent& extent) {
  constexpr double kHalfCircle = kFullCircle / 2;
  constexpr double kWidestEdge = 1;
  if (x.min < kWestmost || x.max > kEastmost || y.min <= -kPole ||
      y.max >= kPole) {
    return false;
  }
  auto part = duckdb::GeometryExtent::Empty();
  part.x_min = x.min;
  part.x_max = x.max;
  part.y_min = y.min;
  part.y_max = y.max;
  const bool wide = x.max - x.min >= kHalfCircle;
  if (arrays.layout.lists == 0) {
    if (wide) {
      part.SetLongitudes(LongitudesOf(arrays.axes[0], valid, elements));
    }
    extent.Merge(part, duckdb::GeometryModel::SPHERE);
    return true;
  }
  if (wide) {
    return false;
  }
  double widest = 0;
  const auto* line = arrays.lists[arrays.layout.lists - 1];
  for (const auto* end = line + lines; line != end; ++line) {
    if (line->length == 0) {
      continue;
    }
    const auto* longitude = arrays.axes[0] + line->offset;
    auto before = longitude[line->length - 1];
    for (idx_t i = 0; i != line->length; ++i) {
      widest = std::max(widest, std::abs(longitude[i] - before));
      before = longitude[i];
    }
  }
  const auto bulge = BulgeOf(widest);
  if (widest > kWidestEdge || part.y_min - bulge <= -kPole ||
      part.y_max + bulge >= kPole) {
    return false;
  }
  part.y_min -= bulge;
  part.y_max += bulge;
  extent.Merge(part, duckdb::GeometryModel::SPHERE);
  return true;
}

bool AddShapes(const ShreddedRows& rows, idx_t count, uint32_t codes,
               duckdb::GeometryModel model, duckdb::GeometryStatsData& stats) {
  const auto vertex = FirstShape(codes).vertex;
  for (auto left = codes; left != 0; left &= left - 1) {
    if (FirstShape(left).vertex != vertex) {
      return false;
    }
  }
  rows.shapes.Flatten();
  const ShapeArrays arrays{rows.shapes};
  const auto& valid = duckdb::FlatVector::Validity(rows.shapes);
  const auto* vector = &rows.shapes;
  auto elements = count;
  idx_t lines = 0;
  for (uint8_t level = 0; level != arrays.layout.lists; ++level) {
    lines = elements;
    const auto* lists = arrays.lists[level];
    bool empty = false;
    for (idx_t list = 0; list != elements; ++list) {
      empty |=
        lists[list].length == 0 && (level != 0 || valid.RowIsValid(list));
    }
    if (empty) {
      return false;
    }
    elements = duckdb::ListVector::GetListSize(*vector);
    vector = &duckdb::ListVector::GetChild(*vector);
  }
  const duckdb::ValidityMask all;
  std::array<Bounds, kAxes> box;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (!HasAxis(vertex, axis)) {
      continue;
    }
    box[axis] = BoundsOf(arrays.axes[axis],
                         arrays.layout.lists == 0 ? valid : all, elements);
    if (box[axis].nan) {
      return false;
    }
  }
  const auto widen = [&](size_t axis, double& min, double& max) {
    min = std::min(min, box[axis].min);
    max = std::max(max, box[axis].max);
  };
  auto& extent = stats.extent;
  if (model == duckdb::GeometryModel::PLANE) {
    widen(0, extent.x_min, extent.x_max);
    widen(1, extent.y_min, extent.y_max);
  } else if (!AddOnSphere(arrays, valid, elements, lines, box[0], box[1],
                          extent)) {
    return false;
  }
  widen(2, extent.z_min, extent.z_max);
  widen(3, extent.m_min, extent.m_max);
  stats.flags.SetHasNonEmptyGeometry();
  stats.flags.SetHasNonEmptyPart();
  for (auto left = codes; left != 0; left &= left - 1) {
    const auto shape = FirstShape(left);
    stats.types.Add(shape.type, shape.vertex);
  }
  return true;
}

void AddBlobs(const duckdb::Vector& blobs, idx_t count,
              duckdb::GeometryModel model, duckdb::GeometryStatsData& stats) {
  const auto rows = blobs.Values<duckdb::string_t>();
  for (idx_t row = 0; row != count; ++row) {
    if (const auto blob = rows[row]; blob.IsValid()) {
      stats.Update(blob.GetValueUnsafe(), model);
    }
  }
}

}  // namespace

duckdb::BaseStatistics StatisticsOf(const duckdb::LogicalType& type,
                                    const ShreddedRows& rows, idx_t count) {
  auto stats = duckdb::BaseStatistics::CreateEmpty(type);
  duckdb::UnifiedVectorFormat format;
  rows.Validity(count, format);
  idx_t valid = 0;
  for (idx_t row = 0; row != count; ++row) {
    valid += format.validity.RowIsValid(format.sel->get_index(row));
  }
  stats.AddCounts(count - valid, valid);
  auto& geometry = duckdb::GeometryStats::GetDataUnsafe(stats);
  const auto model = duckdb::ModelOf(type);
  ShapeCensus census;
  census.Add(rows, count);
  if (census.codes == 0 ||
      AddShapes(rows, count, census.codes, model, geometry)) {
    if (census.others) {
      AddBlobs(rows.others, count, model, geometry);
    }
    return stats;
  }
  duckdb::Vector blobs{type, count};
  Unshred(rows, count, blobs, 0);
  AddBlobs(blobs, count, model, geometry);
  return stats;
}

}  // namespace irs::geo
