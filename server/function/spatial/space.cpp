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
#include <cmath>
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
using irs::geo::Heights;
using irs::geo::PairRule;
using irs::geo::PlaneDistance;
using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::ShapeWriter;
using irs::geo::SpaceAxes;
using irs::geo::SpaceDistance;
using irs::geo::SpaceNearest;
using irs::geo::SpaceShape;
using irs::geo::Vertex;

class SpaceArgument {
 public:
  void Read(const GeometryRow&) noexcept {
    _axes.reset();
    _has_flat = false;
  }

  const SpaceShape& Space(const GeometryRow& row, SpaceAxes axes) {
    if (_axes != axes) {
      _space.Read(row, axes);
      _axes = axes;
    }
    return _space;
  }

  const PlaneShape& Flat(const GeometryRow& row) {
    if (!_has_flat) {
      _flat.Read(row);
      _has_flat = true;
    }
    return _flat;
  }

 private:
  SpaceShape _space;
  PlaneShape _flat{Heights::Keep};
  std::optional<SpaceAxes> _axes;
  bool _has_flat = false;
};

double HeightAt(const PlaneShape& shape, const Point& at) {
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
                           irs::geo::EdgeFoot{at, from, to}.Part());
      }
    }
  }
  return height;
}

struct SpaceState final : FunctionLocalState {
  std::optional<SpaceNearest> Measure(const GeometryRow& left_row,
                                      const GeometryRow& right_row,
                                      bool farthest, double enough = 0) {
    auto& left = this->left.Of(left_row);
    auto& right = this->right.Of(right_row);
    const bool left_has_z = HasZ(left_row.Shape().vertex);
    const bool right_has_z = HasZ(right_row.Shape().vertex);
    has_z = left_has_z || right_has_z;
    if (left_has_z && right_has_z) {
      const auto& own = left.Space(left_row, SpaceAxes::Z);
      const auto& other = right.Space(right_row, SpaceAxes::Z);
      const auto found = farthest ? in_space.Farthest(own, other)
                                  : in_space.Between(own, other, enough);
      return found.IsNothing() ? std::nullopt : std::optional{found};
    }
    const auto& own = left.Flat(left_row);
    const auto& other = right.Flat(right_row);
    const auto found =
      farthest ? distance.Farthest(own, other) : distance.Between(own, other);
    if (found.IsNothing()) {
      return std::nullopt;
    }
    const auto height = left_has_z    ? HeightAt(own, found.left)
                        : right_has_z ? HeightAt(other, found.right)
                                      : 0;
    return SpaceNearest{found.distance,
                        {found.left.x, found.left.y, height},
                        {found.right.x, found.right.y, height}};
  }

  std::optional<double> InSharedAxes(const GeometryRow& left_row,
                                     const GeometryRow& right_row) {
    const auto left_axes = left_row.Shape().vertex;
    const auto right_axes = right_row.Shape().vertex;
    const bool share_z = HasZ(left_axes) && HasZ(right_axes);
    const bool share_m = HasM(left_axes) && HasM(right_axes);
    const auto unless_nothing = [](double found) {
      return std::isinf(found) ? std::nullopt : std::optional{found};
    };
    if (!share_z && !share_m) {
      return unless_nothing(distance
                              .Between(left.Of(left_row).Flat(left_row),
                                       right.Of(right_row).Flat(right_row))
                              .distance);
    }
    const auto axes = !share_m   ? SpaceAxes::Z
                      : !share_z ? SpaceAxes::M
                                 : SpaceAxes::ZAndM;
    const auto& own = left.Of(left_row).Space(left_row, axes);
    const auto& other = right.Of(right_row).Space(right_row, axes);
    if (axes != SpaceAxes::ZAndM) {
      return unless_nothing(in_space.Between(own, other).distance);
    }
    if (!own.Faces().empty() || !other.Faces().empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("<<->> takes a polygon with Z or with M, but not with both"),
        ERR_HINT("ST_Force3DZ and ST_Force3DM leave only one of them."));
    }
    return unless_nothing(in_space.BetweenTimed(own, other));
  }

  VertexType Axes() const noexcept {
    return has_z ? VertexType::XYZ : VertexType::XY;
  }

  ShapeArgument<SpaceArgument> left;
  ShapeArgument<SpaceArgument> right;
  PlaneDistance distance;
  SpaceDistance in_space;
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

void SharedAxesDistances(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& own = BeginChunk<SpaceState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return own.InSharedAxes(left, right);
    });
}

template<bool Farthest>
void SpaceWithin(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<SpaceState>(args, state);
  Evaluate<bool, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double limit) {
      if (limit < 0) {
        irs::geo::ThrowNegativeDistance();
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
  using Ends = std::conditional_t<IsLine, string_t, Vertex>;
  auto& own = BeginChunk<SpaceState>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<Ends, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<Ends> {
      const auto nearest = own.Measure(left, right, Farthest);
      if (!nearest) {
        return std::nullopt;
      }
      if constexpr (IsLine) {
        writer.Begin({GeometryType::LINESTRING, own.Axes()}, 1);
        writer.Part(
          irs::geo::VerticesOf(std::array{nearest->left, nearest->right}));
        writer.End();
        return writer.Finish();
      } else {
        const auto& [x, y, z] = nearest->left;
        return Vertex{.at = {x, y, z}, .axes = own.Axes(), .empty = false};
      }
    });
}

ScalarFunction OfSpace(GeometryAxes reads, const LogicalType& result,
                       scalar_function_t execute, const PairRule* pairs) {
  std::vector<GeoParameter> parameters{Geom("geom1"), Geom("geom2")};
  if (pairs && pairs->farthest != 0) {
    parameters.push_back(Number("distance"));
  }
  return MakeGeoFunction(reads, std::move(parameters), result, execute,
                         {.state = InitGeoState<SpaceState>, .pairs = pairs});
}

constexpr PairRule kDistance{
  .within = "st_3ddwithin",
  .answer = PairRule::Answer::Distance,
  .is_flat = false,
};
constexpr PairRule kDistanceOfSharedAxes{
  .answer = PairRule::Answer::Distance,
  .is_flat = false,
};
constexpr PairRule kFarthest{
  .answer = PairRule::Answer::Distance,
  .extent = irs::geo::Extent::Farthest,
  .is_flat = false,
};
constexpr PairRule kWithin{.farthest = 2, .is_flat = false};
constexpr PairRule kMeet{.is_flat = false};

}  // namespace

ScalarFunction St3DdistanceFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::DOUBLE, SpaceDistances<false>,
                 &kDistance);
}

ScalarFunctionSet GeoDistanceNdFun::GetFunctions() {
  return AsOperator(
    Overloads({OfSpace(kAllAxes, LogicalType::DOUBLE, SharedAxesDistances,
                       &kDistanceOfSharedAxes)}));
}

ScalarFunction St3DmaxdistanceFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::DOUBLE, SpaceDistances<true>,
                 &kFarthest);
}

ScalarFunction St3DdwithinFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::BOOLEAN, SpaceWithin<false>,
                 &kWithin);
}

ScalarFunction St3DdfullywithinFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::BOOLEAN, SpaceWithin<true>, &kWithin);
}

ScalarFunction St3DintersectsFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::BOOLEAN, SpaceIntersects, &kMeet);
}

ScalarFunction St3DclosestpointFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::GEOMETRY(), SpaceEnds<false, false>,
                 nullptr);
}

ScalarFunction St3DshortestlineFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::GEOMETRY(), SpaceEnds<true, false>,
                 nullptr);
}

ScalarFunction St3DlongestlineFun::GetFunction() {
  return OfSpace(kSpaceAxes, LogicalType::GEOMETRY(), SpaceEnds<true, true>,
                 nullptr);
}

}  // namespace duckdb
