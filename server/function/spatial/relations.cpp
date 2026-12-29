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

#include <absl/algorithm/container.h>

#include <array>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/globe_covers.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/json_shapes.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::BoundaryRule;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Globe;
using irs::geo::IntersectionMatrix;
using irs::geo::Location;
using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::PointColumn;
using irs::geo::RelateShape;
using irs::geo::Relation;

struct RelateState final : FunctionLocalState {
  ShapeArgument<RelateShape> left;
  ShapeArgument<RelateShape> right;
  irs::geo::Relate relate;
};

constexpr Relation Mirrored(Relation relation) noexcept {
  using enum Relation;
  switch (relation) {
    case Contains:
      return Within;
    case Within:
      return Contains;
    case Covers:
      return CoveredBy;
    case CoveredBy:
      return Covers;
    case ContainsProperly:
      return WithinProperly;
    case WithinProperly:
      return ContainsProperly;
    default:
      return relation;
  }
}

struct WithPoint {
  static constexpr bool Decides(Relation relation) noexcept {
    using enum Relation;
    return relation == Intersects || relation == Disjoint ||
           relation == Contains || relation == Covers || relation == Touches ||
           relation == ContainsProperly;
  }

  static constexpr bool Holds(Relation relation, Location location) noexcept {
    using enum Relation;
    switch (relation) {
      case Disjoint:
        return location == Location::Exterior;
      case Touches:
        return location == Location::Boundary;
      case Contains:
      case ContainsProperly:
        return location == Location::Interior;
      default:
        return location != Location::Exterior;
    }
  }
};

bool HoldPerPoint(Relation relation, const Vector& areas,
                  ShapeArgument<RelateShape>& area, const Vector& points,
                  idx_t count, Vector& result) {
  if (!WithPoint::Decides(relation) ||
      areas.GetVectorType() != VectorType::CONSTANT_VECTOR ||
      points.GetVectorType() == VectorType::CONSTANT_VECTOR ||
      ConstantVector::IsNull(areas)) {
    return false;
  }
  const PointColumn column{points};
  if (!column.IsReadable()) {
    return false;
  }
  const irs::geo::GeometryRows rows{areas};
  const GeometryRow row{rows, 0};
  if (const auto type = row.Shape().type;
      type != GeometryType::POLYGON && type != GeometryType::MULTIPOLYGON) {
    return false;
  }
  const auto& shape = area.Of(row).Shape();
  if (shape.HasNaN()) {
    return false;
  }
  std::array<bool, 3> holds;
  for (const auto location :
       {Location::Interior, Location::Boundary, Location::Exterior}) {
    holds[static_cast<size_t>(location)] = WithPoint::Holds(relation, location);
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto* out = FlatVector::GetDataMutableUnsafe<bool>(result);
  auto& valid = result.BufferMutable().GetValidityMask();
  for (idx_t at = 0; at != count; ++at) {
    if (!column.IsValid(at)) {
      valid.SetInvalid(at);
      continue;
    }
    out[at] = holds[static_cast<size_t>(shape.Locate(column.At(at)))];
  }
  FlatVector::SetSize(result, count);
  return true;
}

template<Relation R>
void Hold(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<RelateState>(args, state);
  const auto& left = args.data[0];
  const auto& right = args.data[1];
  if (HoldPerPoint(R, left, own.left, right, args.size(), result) ||
      HoldPerPoint(Mirrored(R), right, own.right, left, args.size(), result)) {
    return;
  }
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row) {
      return own.relate.Holds(R, own.left.Of(left_row),
                              own.right.Of(right_row));
    });
}

template<typename IsNear>
void EvaluateNear(DataChunk& args, Vector& result, GlobeState& own,
                  const Globe& globe, IsNear&& is_near) {
  constexpr double kFarthest = 2 * Globe::kTouching;
  if (own.EvaluatePoints(args, result, globe, kFarthest,
                         /*use_spheroid=*/false, is_near)) {
    return;
  }
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return own.MayMeet(globe, left, right, kFarthest,
                         /*use_spheroid=*/false) &&
             is_near(left, right);
    });
}

void GlobeIntersects(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  auto& own = BeginChunk<GlobeState>(args, state);
  EvaluateNear(args, result, own, globe,
               [&](const GeometryRow& left, const GeometryRow& right) {
                 return own.distance.Within(globe, own.left.Of(left),
                                            own.right.Of(right),
                                            Globe::kTouching,
                                            /*use_spheroid=*/false);
               });
}

template<bool FirstCovers>
void GlobeCovers(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  const auto tolerance = Globe::kTouching / globe.OfSphere().Radius();
  auto& own = BeginChunk<GlobeState>(args, state);
  EvaluateNear(args, result, own, globe,
               [&](const GeometryRow& left_row, const GeometryRow& right_row) {
                 const auto& left = own.left.Of(left_row);
                 const auto& right = own.right.Of(right_row);
                 return FirstCovers ? irs::geo::Covers(left, right, tolerance)
                                    : irs::geo::Covers(right, left, tolerance);
               });
}

ScalarFunction OfGeographies(scalar_function_t execute,
                             propagate_filter_t prune) {
  auto function = MakeGeoFunction(
    std::array<GeoParameter, 2>{{{"geog1", LogicalType::GEOGRAPHY()},
                                 {"geog2", LogicalType::GEOGRAPHY()}}},
    LogicalType::BOOLEAN, execute, GlobeData::Bind);
  function.SetInitStateCallback(InitGeoState<GlobeState>);
  function.SetFilterPruneCallback(prune);
  return function;
}

void RelateMatrix(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<RelateState>(args, state);
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return heap.AddString(
        own.relate.MatrixOf(own.left.Of(left), own.right.Of(right)).ToString());
    });
}

void RelateMatrixByRule(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  auto& own = BeginChunk<RelateState>(args, state);
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, GeometryRow, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, int32_t number) {
      const auto rule = magic_enum::enum_cast<BoundaryRule>(number);
      if (!rule) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_Relate takes a boundary node rule from 1 to 4, not ",
                  number),
          ERR_HINT("An end of a line is on the boundary when an odd number of "
                   "lines end there (1), always (2), when several lines end "
                   "there (3), or when only one does (4)."));
      }
      auto& first = own.left.Of(left);
      auto& second = own.right.Of(right);
      first.SetBoundary(*rule);
      second.SetBoundary(*rule);
      return heap.AddString(own.relate.MatrixOf(first, second).ToString());
    });
}

IntersectionMatrix ParseMatrix(const string_t& text) {
  const auto matrix = IntersectionMatrix::Parse(text.AsView());
  if (!matrix) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid intersection matrix \"", text.AsView(),
                            "\": expected 9 of the characters 012TF*"));
  }
  return *matrix;
}

void RelatePattern(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<RelateState>(args, state);
  Evaluate<bool, GeometryRow, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right,
        const string_t& pattern) {
      return own.relate.Matches(ParseMatrix(pattern), own.left.Of(left),
                                own.right.Of(right));
    });
}

void MatchMatrix(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<bool, string_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [](const string_t& matrix, const string_t& pattern) {
      return ParseMatrix(matrix).Matches(ParseMatrix(pattern));
    });
}

ScalarFunction OfGeometries(LogicalType result, scalar_function_t execute,
                            std::optional<GeoParameter> more = std::nullopt) {
  std::vector<GeoParameter> parameters{
    {"geom1", LogicalType::GEOMETRY()},
    {"geom2", LogicalType::GEOMETRY()},
  };
  if (more) {
    parameters.push_back(std::move(*more));
  }
  auto function = MakeGeoFunction(parameters, std::move(result), execute,
                                  GeoTypes::PropagateCRS);
  function.SetInitStateCallback(InitGeoState<RelateState>);
  return function;
}

template<Relation R>
ScalarFunction OfRelation() {
  auto function = OfGeometries(LogicalType::BOOLEAN, Hold<R>);
  using enum Relation;
  if constexpr (R != Disjoint) {
    constexpr auto kRule = [] {
      switch (R) {
        case Contains:
        case Covers:
        case ContainsProperly:
          return BoxRule::FirstCovers;
        case Within:
        case CoveredBy:
        case WithinProperly:
          return BoxRule::SecondCovers;
        case Equals:
          return BoxRule::Same;
        default:
          return BoxRule::Meet;
      }
    }();
    function.SetFilterPruneCallback(PruneByBoxes<kRule>);
  }
  return function;
}

void AddCrossings(const PlaneShape& line, const Point& from, const Point& to,
                  std::vector<int>& turns) {
  const auto box = irs::geo::Box::Of(from, to);
  for (uint32_t at = 0; at + 1 < line.VertexCount(); ++at) {
    const auto start = line.At(at);
    const auto end = line.At(at + 1);
    if (!box.Meets(irs::geo::Box::Of(start, end))) {
      continue;
    }
    const auto side_from = Side(start, end, from);
    const auto side_to = Side(start, end, to);
    const auto side_start = Side(from, to, start);
    const auto side_end = Side(from, to, end);
    if (side_to != 0 && side_from != side_to && side_end != 0 &&
        side_start != side_end) {
      turns.push_back(side_to);
    }
  }
}

void CrossingDirections(DataChunk& args, ExpressionState&, Vector& result) {
  PlaneShape line;
  PlaneShape other;
  std::vector<int> turns;
  Evaluate<int32_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& line_row, const GeometryRow& other_row) {
      if (line_row.Shape().type != GeometryType::LINESTRING ||
          other_row.Shape().type != GeometryType::LINESTRING) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_LineCrossingDirection takes only lines"));
      }
      line.Read(line_row);
      other.Read(other_row);
      turns.clear();
      for (uint32_t at = 0; at + 1 < other.VertexCount(); ++at) {
        AddCrossings(line, other.At(at), other.At(at + 1), turns);
      }
      if (turns.empty()) {
        return 0;
      }
      const auto total = absl::c_accumulate(turns, 0);
      const auto turn = total == 0 ? turns.front() : total > 0 ? 1 : -1;
      const int32_t kind = turns.size() == 1 ? 1 : total == 0 ? 3 : 2;
      return -turn * kind;
    });
}

void ArePointsInCircles(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<bool, GeometryRow, double, double, double>(
    ArgumentsOf(args), args.size(), result,
    [](const GeometryRow& row, double x, double y,
       double radius) -> std::optional<bool> {
      if (!row.IsPoint()) {
        return std::nullopt;
      }
      const auto vertex = PointOf(row);
      if (vertex.empty) {
        return std::nullopt;
      }
      return SquaredGap(Point{vertex.at[0], vertex.at[1]}, Point{x, y}) <
             radius * radius;
    });
}

}  // namespace

ScalarFunctionSet StIntersectsFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfRelation<Relation::Intersects>());
  AddOverJson(set, LogicalType::BOOLEAN);
  set.AddFunction(OfGeographies(GlobeIntersects, PruneByBoxes<BoxRule::Meet>));
  return set;
}

ScalarFunction StDisjointFun::GetFunction() {
  return OfRelation<Relation::Disjoint>();
}

ScalarFunctionSet StContainsFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfRelation<Relation::Contains>());
  AddOverJson(set, LogicalType::BOOLEAN);
  return set;
}

ScalarFunction StWithinFun::GetFunction() {
  return OfRelation<Relation::Within>();
}

ScalarFunction StContainsproperlyFun::GetFunction() {
  return OfRelation<Relation::ContainsProperly>();
}

ScalarFunction StWithinproperlyFun::GetFunction() {
  return OfRelation<Relation::WithinProperly>();
}

ScalarFunctionSet StCoversFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfRelation<Relation::Covers>());
  AddOverJson(set, LogicalType::BOOLEAN);
  set.AddFunction(
    OfGeographies(GlobeCovers<true>, PruneByBoxes<BoxRule::Meet>));
  return set;
}

ScalarFunctionSet StCoveredbyFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfRelation<Relation::CoveredBy>());
  AddOverJson(set, LogicalType::BOOLEAN);
  set.AddFunction(
    OfGeographies(GlobeCovers<false>, PruneByBoxes<BoxRule::Meet>));
  return set;
}

ScalarFunction StCrossesFun::GetFunction() {
  return OfRelation<Relation::Crosses>();
}

ScalarFunction StEqualsFun::GetFunction() {
  return OfRelation<Relation::Equals>();
}

ScalarFunction StOverlapsFun::GetFunction() {
  return OfRelation<Relation::Overlaps>();
}

ScalarFunction StTouchesFun::GetFunction() {
  return OfRelation<Relation::Touches>();
}

ScalarFunctionSet StRelateFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfGeometries(LogicalType::VARCHAR, RelateMatrix));
  set.AddFunction(OfGeometries(LogicalType::BOOLEAN, RelatePattern,
                               GeoParameter{"pattern", LogicalType::VARCHAR}));
  set.AddFunction(
    OfGeometries(LogicalType::VARCHAR, RelateMatrixByRule,
                 GeoParameter{"boundary_node_rule", LogicalType::INTEGER}));
  return set;
}

ScalarFunction StLinecrossingdirectionFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"line1", LogicalType::GEOMETRY()},
               GeoParameter{"line2", LogicalType::GEOMETRY()}},
    LogicalType::INTEGER, CrossingDirections, GeoTypes::PropagateCRS);
}

ScalarFunction StPointinsidecircleFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"point", LogicalType::GEOMETRY()},
               GeoParameter{"center_x", LogicalType::DOUBLE},
               GeoParameter{"center_y", LogicalType::DOUBLE},
               GeoParameter{"radius", LogicalType::DOUBLE}},
    LogicalType::BOOLEAN, ArePointsInCircles);
}

ScalarFunction StRelatematchFun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"matrix", LogicalType::VARCHAR}, {"pattern", LogicalType::VARCHAR}}},
    LogicalType::BOOLEAN, MatchMatrix);
}

}  // namespace duckdb
