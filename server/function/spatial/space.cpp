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

#include <array>
#include <limits>
#include <optional>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/space_distance.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::PlaneDistance;
using irs::geo::PlaneShapeZ;
using irs::geo::Point;
using irs::geo::ShapeWriter;
using irs::geo::SpaceDistance;
using irs::geo::SpaceNearest;
using irs::geo::SpacePoint;
using irs::geo::SpaceShape;

struct SpaceArgument {
  void Read(const GeometryRow& row) {
    space.Read(row);
    flat.Read(row);
  }

  SpaceShape space;
  PlaneShapeZ flat;
};

double HeightAt(const PlaneShapeZ& shape, const Point& at) {
  auto least = std::numeric_limits<double>::infinity();
  auto height = std::numeric_limits<double>::quiet_NaN();
  for (const auto& run : shape.Runs()) {
    const auto last = run.first + run.size - 1;
    for (auto vertex = run.first; vertex <= last; ++vertex) {
      const auto next = run.role == irs::geo::Role::Point || vertex == last
                          ? vertex
                          : vertex + 1;
      const auto from = shape.At(vertex);
      const auto to = shape.At(next);
      const auto gap = irs::geo::SquaredGap(at, from, to);
      if (gap < least) {
        least = gap;
        height = std::lerp(shape.ZAt(vertex), shape.ZAt(next),
                           irs::geo::PartAlong(from, to, at));
      }
    }
  }
  return height;
}

struct SpaceState final : FunctionLocalState {
  std::optional<SpaceNearest> Measure(const GeometryRow& left_row,
                                      const GeometryRow& right_row,
                                      bool farthest, double enough = 0) {
    const auto& [left, left_flat] = this->left.Of(left_row);
    const auto& [right, right_flat] = this->right.Of(right_row);
    if (left.IsEmpty() || right.IsEmpty()) {
      return std::nullopt;
    }
    has_z = left.HasZ() || right.HasZ();
    if (left.HasZ() && right.HasZ()) {
      return farthest ? SpaceDistance::Farthest(left, right)
                      : SpaceDistance::Between(left, right, enough);
    }
    const auto found = farthest ? PlaneDistance::Farthest(left_flat, right_flat)
                                : distance.Between(left_flat, right_flat);
    const auto height = left.HasZ()    ? HeightAt(left_flat, found.left)
                        : right.HasZ() ? HeightAt(right_flat, found.right)
                                       : 0;
    return SpaceNearest{found.distance,
                        {found.left.x, found.left.y, height},
                        {found.right.x, found.right.y, height}};
  }

  VertexType Axes() const noexcept {
    return has_z ? VertexType::XYZ : VertexType::XY;
  }

  ShapeArgument<SpaceArgument> left;
  ShapeArgument<SpaceArgument> right;
  PlaneDistance distance;
  bool has_z = false;
};

template<bool Farthest>
void SpaceDistances(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<SpaceState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<double> {
      const auto nearest = own.Measure(left, right, Farthest);
      return nearest ? std::optional{nearest->distance} : std::nullopt;
    });
}

template<bool Farthest>
void SpaceWithin(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<SpaceState>(args, state);
  Evaluate<bool, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double limit) {
      if (limit < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Tolerance cannot be less than zero"));
      }
      const auto nearest = own.Measure(left, right, Farthest, limit);
      return nearest && nearest->distance <= limit;
    });
}

void SpaceIntersects(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<SpaceState>(args, state);
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      const auto nearest = own.Measure(left, right, /*farthest=*/false);
      return nearest && nearest->distance == 0;
    });
}

template<bool IsLine, bool Farthest>
void SpaceEnds(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<SpaceState>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<string_t> {
      const auto nearest = own.Measure(left, right, Farthest);
      if (!nearest) {
        return std::nullopt;
      }
      const std::array ends{nearest->left, nearest->right};
      const auto* first = const_data_ptr_cast(ends.data());
      writer.Begin(
        {IsLine ? GeometryType::LINESTRING : GeometryType::POINT, own.Axes()},
        1);
      writer.Part(
        {{first, first + sizeof(double), first + 2 * sizeof(double), nullptr},
         sizeof(SpacePoint),
         IsLine ? idx_t{2} : idx_t{1}});
      writer.End();
      return writer.Finish();
    });
}

ScalarFunction OfSpace(const LogicalType& result, scalar_function_t execute,
                       bool takes_distance = false) {
  std::vector<GeoParameter> parameters{{"geom1", LogicalType::GEOMETRY()},
                                       {"geom2", LogicalType::GEOMETRY()}};
  if (takes_distance) {
    parameters.push_back({"distance", LogicalType::DOUBLE});
  }
  auto function =
    MakeGeoFunction(parameters, result, execute, GeoTypes::PropagateCRS);
  function.SetInitStateCallback(InitGeoState<SpaceState>);
  return function;
}

}  // namespace

ScalarFunction St3DdistanceFun::GetFunction() {
  return OfSpace(LogicalType::DOUBLE, SpaceDistances<false>);
}

ScalarFunction St3DmaxdistanceFun::GetFunction() {
  return OfSpace(LogicalType::DOUBLE, SpaceDistances<true>);
}

ScalarFunction St3DdwithinFun::GetFunction() {
  return OfSpace(LogicalType::BOOLEAN, SpaceWithin<false>, true);
}

ScalarFunction St3DdfullywithinFun::GetFunction() {
  return OfSpace(LogicalType::BOOLEAN, SpaceWithin<true>, true);
}

ScalarFunction St3DintersectsFun::GetFunction() {
  return OfSpace(LogicalType::BOOLEAN, SpaceIntersects);
}

ScalarFunction St3DclosestpointFun::GetFunction() {
  return OfSpace(LogicalType::GEOMETRY(), SpaceEnds<false, false>);
}

ScalarFunction St3DshortestlineFun::GetFunction() {
  return OfSpace(LogicalType::GEOMETRY(), SpaceEnds<true, false>);
}

ScalarFunction St3DlongestlineFun::GetFunction() {
  return OfSpace(LogicalType::GEOMETRY(), SpaceEnds<true, true>);
}

}  // namespace duckdb
