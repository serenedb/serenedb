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

#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::BoundaryRule;
using irs::geo::Box;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Globe;
using irs::geo::IntersectionMatrix;
using irs::geo::Location;
using irs::geo::PairRule;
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
  ConstantShape(const irs::geo::GeometryRows& rows,
                ShapeArgument<RelateShape>& argument) {
    using enum GeometryType;
    SDB_ASSERT(rows.IsConstant() && rows.IsValid(0));
    const GeometryRow row{rows, 0};
    const auto type = row.Shape().type;
    _is_area = type == POLYGON || type == MULTIPOLYGON;
    _shape = &argument.Of(row);
  }

  std::optional<Location> Locate(const Point& point) const {
    if (_is_area) {
      return _shape->Shape().Locate(point);
    }
    return point.IsFinite() ? std::optional{_shape->Locate(point).location}
                            : std::nullopt;
  }

 private:
  const RelateShape* _shape;
  bool _is_area;
};

template<typename Holds>
bool HoldPerPoint(Relation relation, const irs::geo::GeometryRows& rows,
                  ShapeArgument<RelateShape>& shape,
                  const irs::geo::GeometryRows& points, idx_t count,
                  Vector& result, Holds&& holds) {
  const irs::geo::PointPlaces places{relation};
  if (!places.Decide() || points.IsConstant()) {
    return false;
  }
  std::optional<ConstantShape> constant;
  if (rows.IsConstant()) {
    constant.emplace(rows, shape);
  }
  const PointColumn column{points, count};
  if (!column.IsReadable()) {
    return false;
  }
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
  const auto count = args.size();
  const irs::geo::GeometryRows left_rows{args.data[0]};
  const irs::geo::GeometryRows right_rows{args.data[1]};
  const auto holds = [&](idx_t row) {
    return own.relate.Holds(R, own.left.Of({left_rows, row}),
                            own.right.Of({right_rows, row}));
  };
  if (HoldPerPoint(R, left_rows, own.left, right_rows, count, result, holds) ||
      HoldPerPoint(Mirrored(R), right_rows, own.right, left_rows, count, result,
                   holds)) {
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
  const auto decided_within =
    points_decide ? std::optional{Globe::kTouching} : std::nullopt;
  if (own.EvaluatePoints(args, result, globe, kFarthest,
                         /*use_spheroid=*/false, decided_within,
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
  const irs::geo::GlobeReach touching{globe, Globe::kTouching,
                                      /*use_spheroid=*/false};
  EvaluateNear(args, result, own, globe, /*points_decide=*/true,
               [&](const GeometryRow& left, const GeometryRow& right) {
                 return own.distance.Within(globe, own.left.Of(left),
                                            own.right.Of(right), touching);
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
      auto& first = own.left.Own(left);
      auto& second = own.right.Own(right);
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

template<Relation R>
constexpr PairRule kRuleOf = PairRule::Of(R);

template<Relation R>
ScalarFunction OfRelation() {
  return MakeGeoFunction(kPlaneAxes, {Geom("geom1"), Geom("geom2")},
                         LogicalType::BOOLEAN, Hold<R>,
                         {.bind = PairData::Bind,
                          .state = InitPairState<RelateState>,
                          .pairs = &kRuleOf<R>,
                          .never_fails = true});
}

template<Relation R>
ScalarFunction OfGeographies(scalar_function_t execute) {
  return MakeGeoFunction(kPlaneAxes, {Geog("geog1"), Geog("geog2")},
                         LogicalType::BOOLEAN, execute,
                         {.bind = GlobeData::Bind,
                          .state = InitPairState<GlobeState>,
                          .pairs = &kRuleOf<R>,
                          .never_fails = true});
}

ScalarFunction OfRelate(std::vector<GeoParameter> parameters,
                        LogicalType result, scalar_function_t execute,
                        const PairRule* pairs = nullptr) {
  return MakeGeoFunction(kPlaneAxes, std::move(parameters), std::move(result),
                         execute,
                         {.bind = PairData::Bind,
                          .state = InitPairState<RelateState>,
                          .pairs = pairs});
}

constexpr PairRule kOfPattern{.pattern = 2};

class CrossingEdges {
 public:
  void Add(const PlaneShape& line, const Point& from, const Point& to) {
    const auto box = Box::Of(from, to);
    _near.clear();
    line.Tree().ForEachLeaf(
      _open, [&](const Box& own) { return own.Meets(box); },
      [&](const irs::geo::EdgeTree::Leaf& leaf) {
        for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
          if (box.Meets(Box::Of(line.At(at), line.At(at + 1)))) {
            _near.push_back(at);
          }
        }
      });
    irs::ordering::UnstableSort(std::span{_near});
    for (const auto at : _near) {
      const auto start = line.At(at);
      const auto end = line.At(at + 1);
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

  std::vector<int> turns;

 private:
  std::vector<irs::geo::EdgeTree::Node> _open;
  std::vector<uint32_t> _near;
};

void CrossingDirections(DataChunk& args, ExpressionState&, Vector& result) {
  PlaneShape line;
  PlaneShape other;
  CrossingEdges crossing;
  Evaluate<int32_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& line_row, const GeometryRow& other_row) {
      constexpr std::string_view kName = "ST_LineCrossingDirection";
      RequireType(line_row, GeometryType::LINESTRING, kName);
      RequireType(other_row, GeometryType::LINESTRING, kName);
      line.Read(line_row);
      other.Read(other_row);
      auto& turns = crossing.turns;
      turns.clear();
      for (uint32_t at = 0; at + 1 < other.VertexCount(); ++at) {
        crossing.Add(line, other.At(at), other.At(at + 1));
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
      return SquaredGap(vertex.Place(), Point{x, y}) < radius * radius;
    });
}

}  // namespace

ScalarFunctionSet StIntersectsFun::GetFunctions() {
  return Overloads({
    OfRelation<Relation::Intersects>(),
    OfGeographies<Relation::Intersects>(GlobeIntersects),
  });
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
  return Overloads({
    OfRelation<Relation::Covers>(),
    OfGeographies<Relation::Covers>(GlobeCovers<true>),
  });
}

ScalarFunctionSet StCoveredbyFun::GetFunctions() {
  return Overloads({
    OfRelation<Relation::CoveredBy>(),
    OfGeographies<Relation::CoveredBy>(GlobeCovers<false>),
  });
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
  return Overloads({
    OfRelate({Geom("geom1"), Geom("geom2")}, LogicalType::VARCHAR,
             RelateMatrix),
    OfRelate({Geom("geom1"), Geom("geom2"), Text("pattern")},
             LogicalType::BOOLEAN, RelatePattern, &kOfPattern),
    OfRelate({Geom("geom1"), Geom("geom2"), Integer("boundary_node_rule")},
             LogicalType::VARCHAR, RelateMatrixByRule),
  });
}

ScalarFunction StLinecrossingdirectionFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom("line1"), Geom("line2")},
                         LogicalType::INTEGER, CrossingDirections);
}

ScalarFunction StPointinsidecircleFun::GetFunction() {
  return MakeGeoFunction(
    kPlaneAxes,
    {Geom("point"), Number("center_x"), Number("center_y"), Number("radius")},
    LogicalType::BOOLEAN, ArePointsInCircles);
}

ScalarFunction StRelatematchFun::GetFunction() {
  return MakeGeoFunction(kNoAxes, {Text("matrix"), Text("pattern")},
                         LogicalType::BOOLEAN, MatchMatrix);
}

}  // namespace duckdb
