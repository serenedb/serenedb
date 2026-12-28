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

#include "iresearch/geo/box_shape.hpp"

#include <span>

namespace irs::geo {
namespace {

using duckdb::GeometryType;

using Corner = std::array<double, kAxes>;

Corner CornerOf(const ShapeRanges& ranges, bool high_x, bool high_y) {
  return {high_x ? ranges[0].max : ranges[0].min,
          high_y ? ranges[1].max : ranges[1].min,
          high_x ? ranges[2].max : ranges[2].min,
          high_x ? ranges[3].max : ranges[3].min};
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

}  // namespace

duckdb::string_t WriteRectangle(const ShapeRanges& ranges,
                                duckdb::VertexType vertex,
                                ShapeWriter& writer) {
  const std::array<Corner, 5> ring{
    CornerOf(ranges, false, false), CornerOf(ranges, false, true),
    CornerOf(ranges, true, true), CornerOf(ranges, true, false),
    CornerOf(ranges, false, false)};
  return WriteCorners({GeometryType::POLYGON, vertex}, ring, writer);
}

duckdb::string_t WriteBox(const ShapeRanges& ranges, duckdb::VertexType vertex,
                          ShapeWriter& writer) {
  const bool narrow = ranges[0].min == ranges[0].max;
  const bool flat = ranges[1].min == ranges[1].max;
  if (!narrow && !flat) {
    return WriteRectangle(ranges, vertex, writer);
  }
  if (narrow && flat) {
    const auto corner = CornerOf(ranges, false, false);
    return WriteCorners({GeometryType::POINT, vertex}, {&corner, 1}, writer);
  }
  return WriteDiagonal(ranges, vertex, writer);
}

duckdb::string_t WriteDiagonal(const ShapeRanges& ranges,
                               duckdb::VertexType vertex, ShapeWriter& writer) {
  return WriteCorners({GeometryType::LINESTRING, vertex},
                      std::array{CornerOf(ranges, false, false),
                                 CornerOf(ranges, true, true)},
                      writer);
}

}  // namespace irs::geo
