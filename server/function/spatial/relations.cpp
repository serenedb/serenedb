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
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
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

class ConstantShape {
 public:
  ConstantShape(const Vector& shapes, ShapeArgument<RelateShape>& argument) {
    using enum GeometryType;
    SDB_ASSERT(!ConstantVector::IsNull(shapes));
    const irs::geo::GeometryRows rows{shapes};
    const GeometryRow row{rows, 0};
    const auto type = row.Shape().type;
    _is_area = type == POLYGON || type == MULTIPOLYGON;
    if (const auto& shape = argument.Of(row); !shape.Shape().HasNaN()) {
      _shape = &shape;
    }
  }

  explicit operator bool() const noexcept { return _shape != nullptr; }

  std::optional<Location> Locate(const Point& point) const {
    if (_is_area) {
      return _shape->Shape().Locate(point);
    }
    return point.IsFinite() ? std::optional{_shape->Locate(point).location}
                            : std::nullopt;
  }

 private:
  const RelateShape* _shape = nullptr;
  bool _is_area = false;
};

template<typename Holds>
bool HoldPerPoint(Relation relation, const Vector& shapes,
                  ShapeArgument<RelateShape>& shape, const Vector& points,
                  idx_t count, Vector& result, Holds&& holds) {
  const irs::geo::PointPlaces places{relation};
  if (!places.Decide() ||
      points.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return false;
  }
  std::optional<ConstantShape> constant;
  if (shapes.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !constant.emplace(shapes, shape)) {
    return false;
  }
  const PointColumn column{points, count};
  if (!column.IsReadable()) {
    return false;
  }
  const irs::geo::GeometryRows rows{shapes};
  const auto locate = [&](idx_t row) -> std::optional<Location> {
    const auto point = column.At(row);
    if (constant) {
      return constant->Locate(point);
    }
    if (!point.IsFinite()) {
      return std::nullopt;
    }
    irs::geo::PointInArea found{point, /*all_finite=*/false};
    GeometryRow{rows, row}.Read(found);
    return found.Found();
  };
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto* out = FlatVector::GetDataMutableUnsafe<bool>(result);
  auto& valid = result.BufferMutable().GetValidityMask();
  for (idx_t row = 0; row != count; ++row) {
    if (!column.IsValid(row) || !rows.IsValid(row)) {
      valid.SetInvalid(row);
      continue;
    }
    const auto location = locate(row);
    out[row] = location ? places.Hold(*location) : holds(row);
  }
  FlatVector::SetSize(result, count);
  return true;
}

template<Relation R>
void Hold(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<RelateState>(args, state);
  const auto& left = args.data[0];
  const auto& right = args.data[1];
  const auto count = args.size();
  const irs::geo::GeometryRows left_rows{left};
  const irs::geo::GeometryRows right_rows{right};
  const auto holds = [&](idx_t row) {
    return own.relate.Holds(R, own.left.Of({left_rows, row}),
                            own.right.Of({right_rows, row}));
  };
  if (HoldPerPoint(R, left, own.left, right, count, result, holds) ||
      HoldPerPoint(Mirrored(R), right, own.right, left, count, result, holds)) {
    return;
  }
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), count, result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row) {
      return own.relate.Holds(R, own.left.Of(left_row),
                              own.right.Of(right_row));
    },
    irs::geo::kByShape);
}

template<typename IsNear>
void EvaluateNear(DataChunk& args, Vector& result, GlobeState& own,
                  const Globe& globe, bool points_decide, IsNear&& is_near) {
  constexpr double kFarthest = 2 * Globe::kTouching;
  const auto reach =
    points_decide ? std::optional<irs::geo::GlobeReach>{std::in_place, globe,
                                                        Globe::kTouching, false}
                  : std::nullopt;
  if (own.EvaluatePoints(args, result, globe, kFarthest,
                         /*use_spheroid=*/false, reach,
                         GlobeState::Undecided::Ask, is_near)) {
    return;
  }
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return own.MayMeet(globe, left, right, kFarthest,
                         /*use_spheroid=*/false) &&
             is_near(left, right);
    },
    irs::geo::kByShape);
}

void GlobeIntersects(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  auto& own = BeginChunk<GlobeState>(args, state);
  EvaluateNear(args, result, own, globe, /*points_decide=*/true,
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
  auto& own = BeginChunk<GlobeState>(args, state);
  const auto& cover = FirstCovers ? own.left : own.right;
  EvaluateNear(args, result, own, globe, /*points_decide=*/cover.IsConstant(),
               [&](const GeometryRow& left_row, const GeometryRow& right_row) {
                 const auto& left = own.left.Of(left_row);
                 const auto& right = own.right.Of(right_row);
                 return FirstCovers ? own.distance.Covers(globe, left, right)
                                    : own.distance.Covers(globe, right, left);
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
  return ReadsOnly(kPlaneAxes, NeverFailing(std::move(function)));
}

void RelateMatrix(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<RelateState>(args, state);
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return heap.AddString(
        own.relate.MatrixOf(own.left.Of(left), own.right.Of(right)).ToString());
    },
    irs::geo::kByShape);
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
    },
    irs::geo::kByShape);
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
    },
    irs::geo::kByShape);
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
  return ReadsOnly(kPlaneAxes, std::move(function));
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
  return NeverFailing(std::move(function));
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
  set.AddFunction(OfGeographies(GlobeIntersects, PruneByBoxes<BoxRule::Meet>));
  return set;
}

ScalarFunction StDisjointFun::GetFunction() {
  return OfRelation<Relation::Disjoint>();
}

ScalarFunction StContainsFun::GetFunction() {
  return OfRelation<Relation::Contains>();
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
  set.AddFunction(
    OfGeographies(GlobeCovers<true>, PruneByBoxes<BoxRule::Meet>));
  return set;
}

ScalarFunctionSet StCoveredbyFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfRelation<Relation::CoveredBy>());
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
  return ReadsOnly(
    kPlaneAxes,
    MakeGeoFunction(std::array{GeoParameter{"line1", LogicalType::GEOMETRY()},
                               GeoParameter{"line2", LogicalType::GEOMETRY()}},
                    LogicalType::INTEGER, CrossingDirections,
                    GeoTypes::PropagateCRS));
}

ScalarFunction StPointinsidecircleFun::GetFunction() {
  return ReadsOnly(
    kPlaneAxes,
    MakeGeoFunction(std::array{GeoParameter{"point", LogicalType::GEOMETRY()},
                               GeoParameter{"center_x", LogicalType::DOUBLE},
                               GeoParameter{"center_y", LogicalType::DOUBLE},
                               GeoParameter{"radius", LogicalType::DOUBLE}},
                    LogicalType::BOOLEAN, ArePointsInCircles));
}

ScalarFunction StRelatematchFun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"matrix", LogicalType::VARCHAR}, {"pattern", LogicalType::VARCHAR}}},
    LogicalType::BOOLEAN, MatchMatrix);
}

}  // namespace duckdb
