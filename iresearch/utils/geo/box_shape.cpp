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

#include "iresearch/utils/geo/box_shape.hpp"

#include <bit>
#include <cstdint>
#include <limits>
#include <span>

namespace irs::geo {
namespace {

using duckdb::GeometryType;

using Corner = std::array<double, kAxes>;

constexpr uint32_t kLow = 0;
constexpr uint32_t kX = 1;
constexpr uint32_t kY = 2;
constexpr uint32_t kZ = 4;
constexpr uint32_t kHigh = (1U << kAxes) - 1;

Corner CornerOf(const ShapeRanges& ranges, uint32_t high_axes) {
  Corner corner;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    const auto& range = ranges[axis];
    corner[axis] = range.IsEmpty() ? std::numeric_limits<double>::quiet_NaN()
                   : (high_axes >> axis & 1) != 0 ? range.max
                                                  : range.min;
  }
  return corner;
}

duckdb::string_t WriteCorners(duckdb::GeometryShape shape,
                              std::span<const Corner> corners,
                              ShapeWriter& writer) {
  const auto* first = duckdb::const_data_ptr_cast(corners.data());
  std::array<duckdb::const_data_ptr_t, kAxes> axes;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    axes[axis] = first + axis * sizeof(double);
  }
  writer.Begin(shape, 1);
  writer.Part(Vertices{axes, sizeof(Corner), corners.size()});
  writer.End();
  return writer.Finish();
}

duckdb::string_t WriteSides(const ShapeRanges& ranges,
                            duckdb::VertexType vertex, uint32_t first_axis,
                            ShapeWriter& writer) {
  const std::array<Corner, 5> ring{
    CornerOf(ranges, kLow), CornerOf(ranges, first_axis),
    CornerOf(ranges, kHigh), CornerOf(ranges, kHigh & ~first_axis),
    CornerOf(ranges, kLow)};
  return WriteCorners({GeometryType::POLYGON, vertex}, ring, writer);
}

}  // namespace

duckdb::string_t WriteRectangle(const ShapeRanges& ranges,
                                duckdb::VertexType vertex,
                                ShapeWriter& writer) {
  return WriteSides(ranges, vertex, kY, writer);
}

duckdb::string_t WriteBox(const ShapeRanges& ranges, duckdb::VertexType vertex,
                          ShapeWriter& writer) {
  const auto& [x, y, z, m] = ranges;
  const uint32_t wide = (x.min != x.max ? kX : 0) | (y.min != y.max ? kY : 0) |
                        (!z.IsEmpty() && z.min != z.max ? kZ : 0);
  if (wide == 0) {
    const auto corner = CornerOf(ranges, kLow);
    return WriteCorners({GeometryType::POINT, vertex}, {&corner, 1}, writer);
  }
  if (std::has_single_bit(wide)) {
    return WriteDiagonal(ranges, vertex, writer);
  }
  return WriteSides(ranges, vertex, (wide & kY) != 0 ? kY : kX, writer);
}

duckdb::string_t WriteDiagonal(const ShapeRanges& ranges,
                               duckdb::VertexType vertex, ShapeWriter& writer) {
  return WriteCorners(
    {GeometryType::LINESTRING, vertex},
    std::array{CornerOf(ranges, kLow), CornerOf(ranges, kHigh)}, writer);
}

}  // namespace irs::geo
