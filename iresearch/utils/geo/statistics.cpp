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

#include "iresearch/utils/geo/statistics.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <optional>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/vector/flat.hpp"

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

class HalvesOfGlobe {
 public:
  void Add(double west, double east) noexcept {
    if (west < 0) {
      _west.min = std::min(_west.min, west);
      _west.max = std::max(_west.max, std::min(east, 0.0));
    }
    if (east >= 0) {
      _east.min = std::min(_east.min, std::max(west, 0.0));
      _east.max = std::max(_east.max, east);
    }
  }

  Longitudes Both() const noexcept {
    const Longitudes east{_east.min, _east.max};
    if (_west.min > _west.max) {
      return east;
    }
    const Longitudes west{_west.min, _west.max};
    return _east.min > _east.max ? west : west.Merged(east);
  }

 private:
  Bounds _west;
  Bounds _east;
};

duckdb::Vector VectorOf(const duckdb::LogicalType& type,
                        const ShreddedRows& rows, idx_t count) {
  auto data = ShreddedRows{duckdb::Vector::Ref(rows.shapes),
                           duckdb::Vector::Ref(rows.kinds),
                           duckdb::Vector::Ref(rows.others)}
                .Assemble(ShreddedType(type, rows.shapes.GetType()), count);
  duckdb::Vector shapes{type, nullptr};
  shapes.Shred(data, count);
  return shapes;
}

class EachShape {
 public:
  EachShape(const duckdb::Vector& shapes, duckdb::GeometryStatsData& stats)
    : _rows{shapes}, _stats{stats}, _model{duckdb::ModelOf(shapes.GetType())} {}

  void Add(idx_t row) {
    if (!_rows.IsValid(row)) {
      return;
    }
    const auto shape = _rows.ShapeAt(row);
    _stats.types.Add(shape.type, shape.vertex);
    if (_model == duckdb::GeometryModel::SPHERE) {
      SphereBox box;
      _rows.Read(row, box);
      _stats.extent.Merge(box.Extent(), _model);
      AddFlags(box.VertexCount() == 0, box.HasEmpty());
      return;
    }
    RangesSink<kAxes> box;
    _rows.Read(row, box);
    const auto widen = [&](size_t axis, double& min, double& max) {
      const auto& range = box.ranges[axis];
      min = range.nan ? duckdb::GeometryExtent::UNKNOWN_MIN
                      : std::min(min, range.min);
      max = range.nan ? duckdb::GeometryExtent::UNKNOWN_MAX
                      : std::max(max, range.max);
    };
    auto& extent = _stats.extent;
    widen(0, extent.x_min, extent.x_max);
    widen(1, extent.y_min, extent.y_max);
    widen(2, extent.z_min, extent.z_max);
    widen(3, extent.m_min, extent.m_max);
    AddFlags(box.empty, box.has_empty_part);
  }

 private:
  void AddFlags(bool is_empty, bool has_empty_part) {
    if (is_empty) {
      _stats.flags.SetHasEmptyGeometry();
    } else {
      _stats.flags.SetHasNonEmptyGeometry();
    }
    if (has_empty_part) {
      _stats.flags.SetHasEmptyPart();
    } else {
      _stats.flags.SetHasNonEmptyPart();
    }
  }

  GeometryRows _rows;
  duckdb::GeometryStatsData& _stats;
  duckdb::GeometryModel _model;
};

struct LinesOnGlobe {
  static constexpr double kWidestEdge = 1;

  bool Add(const double* xs, const double* ys, idx_t count) noexcept {
    Bounds x;
    Bounds y;
    double widest = 0;
    auto before = xs[0];
    for (idx_t at = 0; at != count; ++at) {
      x.min = std::min(x.min, xs[at]);
      x.max = std::max(x.max, xs[at]);
      y.min = std::min(y.min, ys[at]);
      y.max = std::max(y.max, ys[at]);
      widest = std::max(widest, std::abs(xs[at] - before));
      before = xs[at];
    }
    const auto bulge = BulgeOf(widest);
    if (widest > kWidestEdge || y.min - bulge <= -kPole ||
        y.max + bulge >= kPole) {
      return false;
    }
    longitudes.Add(x.min, x.max);
    latitudes.min = std::min(latitudes.min, y.min - bulge);
    latitudes.max = std::max(latitudes.max, y.max + bulge);
    return true;
  }

  HalvesOfGlobe longitudes;
  Bounds latitudes;
};

double WidestEdge(const ShapeArrays& arrays, idx_t lines) noexcept {
  double widest = 0;
  const auto* line = arrays.lists[arrays.layout.lists - 1];
  for (const auto* end = line + lines; line != end; ++line) {
    const auto* const longitude = arrays.axes[0] + line->offset;
    for (idx_t at = 1; at < line->length; ++at) {
      widest = std::max(widest, std::abs(longitude[at] - longitude[at - 1]));
    }
  }
  return widest;
}

void AddOnSphere(const duckdb::LogicalType& type, const ShreddedRows& rows,
                 const ShapeArrays& arrays, const duckdb::ValidityMask& valid,
                 idx_t count, idx_t lines, const Bounds& x, const Bounds& y,
                 duckdb::GeometryStatsData& stats) {
  constexpr double kHalfCircle = kFullCircle / 2;
  const auto merge = [&](const Longitudes& longitudes,
                         const Bounds& latitudes) {
    auto part = duckdb::GeometryExtent::Empty();
    part.SetLongitudes(longitudes);
    part.y_min = latitudes.min;
    part.y_max = latitudes.max;
    stats.extent.Merge(part, duckdb::GeometryModel::SPHERE);
  };
  const bool is_wide = x.max - x.min >= kHalfCircle;
  const bool at_pole = y.min <= -kPole || y.max >= kPole;
  if (arrays.layout.lists == 0) {
    HalvesOfGlobe longitudes;
    for (idx_t row = 0; is_wide && row != count; ++row) {
      if (valid.RowIsValid(row)) {
        longitudes.Add(arrays.axes[0][row], arrays.axes[0][row]);
      }
    }
    merge(at_pole   ? Longitudes::All()
          : is_wide ? longitudes.Both()
                    : Longitudes{x.min, x.max},
          y);
    return;
  }
  if (!is_wide && !at_pole) {
    const auto widest = WidestEdge(arrays, lines);
    const auto bulge = BulgeOf(widest);
    if (widest <= LinesOnGlobe::kWidestEdge && y.min - bulge > -kPole &&
        y.max + bulge < kPole) {
      merge({x.min, x.max}, {.min = y.min - bulge, .max = y.max + bulge});
      return;
    }
  }
  LinesOnGlobe simple;
  std::optional<duckdb::Vector> shapes;
  std::optional<EachShape> exact;
  const auto deepest = static_cast<uint8_t>(arrays.layout.lists - 1);
  for (idx_t row = 0; row != count; ++row) {
    if (!valid.RowIsValid(row)) {
      continue;
    }
    idx_t line = row;
    idx_t end = row + 1;
    for (uint8_t level = 0; level != deepest; ++level) {
      const auto& last = arrays.lists[level][end - 1];
      line = arrays.lists[level][line].offset;
      end = last.offset + last.length;
    }
    const auto before = simple;
    for (; line != end; ++line) {
      const auto& corners = arrays.lists[deepest][line];
      if (!simple.Add(arrays.axes[0] + corners.offset,
                      arrays.axes[1] + corners.offset, corners.length)) {
        break;
      }
    }
    if (line != end) {
      simple = before;
      if (!exact) {
        shapes.emplace(VectorOf(type, rows, count));
        exact.emplace(*shapes, stats);
      }
      exact->Add(row);
    }
  }
  if (simple.latitudes.min <= simple.latitudes.max) {
    merge(simple.longitudes.Both(), simple.latitudes);
  }
}

bool AddTogether(const duckdb::LogicalType& type, const ShreddedRows& rows,
                 idx_t count, uint32_t codes,
                 duckdb::GeometryStatsData& stats) {
  const auto vertex = FirstShape(codes).vertex;
  for (auto left = codes; left != 0; left &= left - 1) {
    if (FirstShape(left).vertex != vertex) {
      return false;
    }
  }
  if (rows.shapes.GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
    return false;
  }
  const ShapeArrays arrays{rows.shapes};
  const auto& valid = duckdb::FlatVector::Validity(rows.shapes);
  auto elements = count;
  idx_t lines = 0;
  for (uint8_t level = 0; level != arrays.layout.lists; ++level) {
    lines = elements;
    const auto* lists = arrays.lists[level];
    bool is_simple = true;
    idx_t next = 0;
    for (idx_t list = 0; list != elements; ++list) {
      const bool is_null = level == 0 && !valid.RowIsValid(list);
      const auto length = is_null ? 0 : lists[list].length;
      is_simple &= is_null || (length != 0 && lists[list].offset == next);
      next += length;
    }
    if (!is_simple) {
      return false;
    }
    elements = next;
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
  if (duckdb::ModelOf(type) == duckdb::GeometryModel::SPHERE) {
    AddOnSphere(type, rows, arrays, valid, count, lines, box[0], box[1], stats);
  } else {
    widen(0, extent.x_min, extent.x_max);
    widen(1, extent.y_min, extent.y_max);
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

void AddShapes(const duckdb::LogicalType& type, const ShreddedRows& rows,
               idx_t count, duckdb::GeometryStatsData& stats) {
  ShapeCensus census;
  census.Add(rows, count);
  if (census.codes != 0 &&
      !AddTogether(type, rows, count, census.codes, stats)) {
    const auto shapes = VectorOf(type, rows, count);
    EachShape each{shapes, stats};
    for (idx_t row = 0; row != count; ++row) {
      each.Add(row);
    }
  } else if (census.others) {
    AddBlobs(rows.others, count, duckdb::ModelOf(type), stats);
  }
}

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
  AddShapes(type, rows, count, duckdb::GeometryStats::GetDataUnsafe(stats));
  return stats;
}

}  // namespace irs::geo
