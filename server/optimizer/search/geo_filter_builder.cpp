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

#include "server/optimizer/search/geo_filter_builder.hpp"

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/geo_check.hpp"
#include "server/execution/index_scan/nearest.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"

namespace sdb::connector {
namespace {

using duckdb::BoundComparisonExpression;
using duckdb::BoundFunctionExpression;
using duckdb::Expression;
using duckdb::ExpressionType;
using duckdb::LogicalTypeId;
using irs::geo::CellSearch;
using irs::geo::Extent;
using irs::geo::GeometryRow;
using irs::geo::Globe;
using irs::geo::SearchReach;
using irs::geo::StoredCells;
using irs::utils::downCast;

struct GeoCall {
  enum class Result : uint8_t {
    Relation,
    Within,
    Distance,
  };

  enum class Inside : uint8_t {
    Unknown,
    Matches,
    MatchesAsFirst,
    MatchesAsSecond,
  };

  Result result = Result::Relation;
  Extent extent = Extent::Shape;
  Inside inside = Inside::Unknown;
  uint8_t farthest = 2;
  uint8_t use_spheroid = 0;
  bool is_flat = true;
  bool is_near_when_true = true;
};

const irs::containers::FlatHashMap<std::string_view, GeoCall> kGeoCalls = [] {
  using enum GeoCall::Result;
  using enum GeoCall::Inside;
  constexpr GeoCall kBoxes{.extent = Extent::Box};
  constexpr GeoCall kBoxesInSpace{.extent = Extent::Box, .is_flat = false};
  return irs::containers::FlatHashMap<std::string_view, GeoCall>{
    {"geometry_above", {.extent = Extent::Above}},
    {"geometry_below", {.extent = Extent::Below}},
    {"geometry_contained_3d", kBoxesInSpace},
    {"geometry_contains", {.extent = Extent::Box, .inside = MatchesAsSecond}},
    {"geometry_contains_3d", kBoxesInSpace},
    {"geometry_contains_nd", kBoxesInSpace},
    {"geometry_distance_box", {.result = Distance, .extent = Extent::Box}},
    {"geometry_distance_centroid", {.result = Distance, .inside = Matches}},
    {"geometry_distance_centroid_nd", {.result = Distance, .is_flat = false}},
    {"geometry_left", {.extent = Extent::Left}},
    {"geometry_overabove", {.extent = Extent::Above}},
    {"geometry_overbelow", {.extent = Extent::Below}},
    {"geometry_overlaps", {.extent = Extent::Box, .inside = Matches}},
    {"geometry_overlaps_3d", kBoxesInSpace},
    {"geometry_overlaps_nd", kBoxesInSpace},
    {"geometry_overleft", {.extent = Extent::Left}},
    {"geometry_overright", {.extent = Extent::Right}},
    {"geometry_right", {.extent = Extent::Right}},
    {"geometry_same", kBoxes},
    {"geometry_same_3d", kBoxesInSpace},
    {"geometry_same_nd", kBoxesInSpace},
    {"geometry_within", {.extent = Extent::Box, .inside = MatchesAsFirst}},
    {"geometry_within_nd", kBoxesInSpace},
    {"st_3ddfullywithin", {.result = Within, .is_flat = false}},
    {"st_3ddistance", {.result = Distance, .is_flat = false}},
    {"st_3ddwithin", {.result = Within, .is_flat = false}},
    {"st_3dintersects", {.is_flat = false}},
    {"st_3dmaxdistance",
     {.result = Distance, .extent = Extent::Farthest, .is_flat = false}},
    {"st_contains", {.inside = MatchesAsSecond}},
    {"st_containsproperly", {.inside = MatchesAsSecond}},
    {"st_coveredby", {.inside = MatchesAsFirst}},
    {"st_covers", {.inside = MatchesAsSecond}},
    {"st_crosses", {}},
    {"st_dfullywithin", {.result = Within}},
    {"st_disjoint", {.inside = Matches, .is_near_when_true = false}},
    {"st_distance", {.result = Distance, .inside = Matches, .use_spheroid = 2}},
    {"st_distance_between",
     {.result = Within, .extent = Extent::Centroid, .farthest = 3}},
    {"st_distance_centroid",
     {.result = Distance, .extent = Extent::Centroid, .inside = Matches}},
    {"st_distancesphere", {.result = Distance, .inside = Matches}},
    {"st_dwithin", {.result = Within, .inside = Matches, .use_spheroid = 3}},
    {"st_equals", {}},
    {"st_frechetdistance", {.result = Distance, .extent = Extent::Vertex}},
    {"st_hausdorffdistance", {.result = Distance, .extent = Extent::Vertex}},
    {"st_intersects", {.inside = Matches}},
    {"st_maxdistance",
     {.result = Distance, .extent = Extent::Farthest, .inside = Matches}},
    {"st_orderingequals", {.is_flat = false}},
    {"st_overlaps", {}},
    {"st_touches", {}},
    {"st_within", {.inside = MatchesAsFirst}},
  };
}();

bool IsAboutBoxes(Extent extent) noexcept {
  switch (extent) {
    case Extent::Shape:
    case Extent::Centroid:
    case Extent::Vertex:
    case Extent::Farthest:
      return false;
    default:
      return true;
  }
}

Extent Mirrored(Extent extent) noexcept {
  switch (extent) {
    case Extent::Left:
      return Extent::Right;
    case Extent::Right:
      return Extent::Left;
    case Extent::Below:
      return Extent::Above;
    case Extent::Above:
      return Extent::Below;
    default:
      return extent;
  }
}

struct GeoPredicate {
  const BoundFunctionExpression& call;
  GeoCall kind;
  const Expression* farthest = nullptr;
  bool is_near_when_true = true;
  bool is_strict = false;
};

bool IsShape(const Expression& expr) {
  return duckdb::GeoType::IsGeo(expr.GetReturnType());
}

bool IsOnPlane(const Expression& expr) {
  return expr.GetReturnType().id() == LogicalTypeId::GEOMETRY;
}

const GeoCall* FindGeoCall(const Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& call = downCast<BoundFunctionExpression>(expr);
  const auto& children = call.GetChildren();
  if (children.size() < 2 || !IsShape(*children[0]) || !IsShape(*children[1])) {
    return nullptr;
  }
  return irs::FindIn(kGeoCalls, call.Function().GetPrimaryName());
}

const GeoCall* FindGeoDistance(const Expression& expr) {
  const auto* kind = FindGeoCall(expr);
  return kind && kind->result == GeoCall::Result::Distance ? kind : nullptr;
}

std::optional<GeoPredicate> PredicateOf(const Expression& expr) {
  if (const auto* kind = FindGeoCall(expr);
      kind && kind->result != GeoCall::Result::Distance) {
    const auto& call = downCast<BoundFunctionExpression>(expr);
    return GeoPredicate{
      .call = call,
      .kind = *kind,
      .farthest = kind->result == GeoCall::Result::Within
                    ? call.GetChildren()[kind->farthest].get()
                    : nullptr,
      .is_near_when_true = kind->is_near_when_true,
    };
  }
  if (expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    const auto& between = downCast<BoundFunctionExpression>(expr);
    const auto& input = duckdb::BoundBetweenExpression::Input(between);
    const auto* found = FindGeoDistance(input);
    if (!found) {
      return std::nullopt;
    }
    auto kind = *found;
    kind.inside = GeoCall::Inside::Unknown;
    return GeoPredicate{
      .call = downCast<BoundFunctionExpression>(input),
      .kind = kind,
      .farthest = &duckdb::BoundBetweenExpression::UpperBound(between),
    };
  }
  if (!BoundComparisonExpression::IsComparison(expr)) {
    return std::nullopt;
  }
  const auto& comparison = downCast<BoundFunctionExpression>(expr);
  const auto [left, right, type] =
    BoundComparisonExpression::ConstantOnTheRight(comparison);
  const auto near = [&] -> std::optional<bool> {
    switch (type) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return true;
      case ExpressionType::COMPARE_NOTEQUAL:
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return false;
      default:
        return std::nullopt;
    }
  }();
  if (!near) {
    return std::nullopt;
  }
  if (const auto* found = FindGeoDistance(left)) {
    auto kind = *found;
    if (type == ExpressionType::COMPARE_EQUAL ||
        type == ExpressionType::COMPARE_NOTEQUAL) {
      kind.inside = GeoCall::Inside::Unknown;
    }
    return GeoPredicate{
      .call = downCast<BoundFunctionExpression>(left),
      .kind = kind,
      .farthest = &right,
      .is_near_when_true = *near,
      .is_strict = type == ExpressionType::COMPARE_LESSTHAN ||
                   type == ExpressionType::COMPARE_GREATERTHANOREQUALTO,
    };
  }
  if (IsShape(left) && IsShape(right) &&
      (type == ExpressionType::COMPARE_EQUAL ||
       type == ExpressionType::COMPARE_NOTEQUAL)) {
    return GeoPredicate{
      .call = comparison, .kind = {}, .is_near_when_true = *near};
  }
  return std::nullopt;
}

std::optional<duckdb::Value> ConstantOf(const FilterContext& ctx,
                                        const Expression& expr) {
  if (const auto* known = TryGetConstant(expr);
      known && known->type().id() == expr.GetReturnType().id()) {
    return *known;
  }
  duckdb::Value value;
  if (!expr.IsFoldable() || !duckdb::ExpressionExecutor::TryEvaluateFoldable(
                              ctx.client_context, expr, value)) {
    return std::nullopt;
  }
  return value;
}

struct ShapeColumn {
  const SearchColumnInfo& info;
  const Expression& shape;

  bool IsOnPlane() const {
    return info.logical_type.id() == LogicalTypeId::GEOMETRY;
  }

  std::unique_ptr<Expression> Read() const {
    return std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::Identifier{shape.ToString()}, shape.GetReturnType(), 0ULL);
  }
};

std::optional<ShapeColumn> FindShapeColumn(const FilterContext& ctx,
                                           const Expression& operand) {
  const bool on_plane = IsOnPlane(operand);
  for (const auto* shape = &operand;
       IsShape(*shape) && (!on_plane || IsOnPlane(*shape));) {
    if (const auto* info = FindColumnInfoForExpr(ctx, *shape);
        info && irs::field_limits::valid(info->stored)) {
      return ShapeColumn{*info, *shape};
    }
    if (!duckdb::BoundCastExpression::IsCast(*shape)) {
      break;
    }
    shape = &duckdb::BoundCastExpression::Child(
      downCast<BoundFunctionExpression>(*shape));
  }
  return std::nullopt;
}

void ReplaceShape(std::unique_ptr<Expression>& expr,
                  const ShapeColumn& column) {
  if (expr->Equals(column.shape)) {
    expr = column.Read();
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr,
    [&](std::unique_ptr<Expression>& child) { ReplaceShape(child, column); });
}

double NumberOf(const FilterContext& ctx, const Expression& expr) {
  const auto value = ConstantOf(ctx, expr);
  return value && !value->IsNull() ? value->GetValue<double>()
                                   : std::numeric_limits<double>::quiet_NaN();
}

struct Question {
  duckdb::Value shape;
  Extent extent = Extent::Shape;
  double farthest = 0;
  Globe globe;
  std::optional<bool> use_spheroid;
};

Question QuestionOf(const FilterContext& ctx, const GeoPredicate& predicate,
                    bool column_is_first) {
  const auto& call = predicate.call;
  const auto& arguments = call.GetChildren();
  const bool on_own_sphere =
    call.Function().GetPrimaryName() == "st_distancesphere" &&
    arguments.size() == 3;
  const auto& [_, kind, farthest, is_near_when_true, is_strict] = predicate;
  const auto use_spheroid = [&] -> std::optional<bool> {
    if (kind.use_spheroid == 0 || IsOnPlane(*arguments[0])) {
      return false;
    }
    const auto value = ConstantOf(ctx, *arguments[kind.use_spheroid]);
    return value && !value->IsNull()
             ? std::optional{duckdb::BooleanValue::Get(*value)}
             : std::nullopt;
  }();
  return {
    .shape = ConstantOf(ctx, *arguments[column_is_first ? 1 : 0])
               .value_or(duckdb::Value{}),
    .extent = column_is_first ? kind.extent : Mirrored(kind.extent),
    .farthest = farthest                   ? NumberOf(ctx, *farthest)
                : IsOnPlane(*arguments[0]) ? 0
                                           : Globe::kTouching,
    .globe =
      Globe{on_own_sphere ? irs::geo::Spheroid{NumberOf(ctx, *arguments[2]), 0}
                          : duckdb::SpheroidOf(arguments[0]->GetReturnType())},
    .use_spheroid = use_spheroid,
  };
}

CellSearch::ptr CellsNear(const ShapeColumn& column, const Question& question) {
  if (question.shape.IsNull() || !(question.farthest >= 0) ||
      std::isinf(question.farthest) || !question.use_spheroid ||
      !(question.globe.OfSphere().Radius() > 0)) {
    return nullptr;
  }
  const auto& blob = duckdb::StringValue::Get(question.shape);
  const GeometryRow row{duckdb::string_t{blob}};
  if (question.shape.type().id() == LogicalTypeId::GEOMETRY) {
    return CellSearch::OnPlane(row, question.extent, question.farthest);
  }
  const SearchReach reach{question.globe, question.farthest,
                          *question.use_spheroid};
  return column.IsOnPlane()
           ? CellSearch::OnMapOfGlobe(row, question.extent, reach)
           : CellSearch::OnGlobe(row, question.extent, reach);
}

bool MatchInside(const GeoPredicate& predicate, const Question& question,
                 bool column_is_first) {
  using enum GeoCall::Inside;
  const auto inside = predicate.kind.inside;
  return (inside == Matches ||
          inside == (column_is_first ? MatchesAsFirst : MatchesAsSecond)) &&
         !(predicate.is_strict && question.farthest == 0);
}

std::unique_ptr<Expression> WantedRows(const Expression& expr,
                                       const ShapeColumn& column, bool negated,
                                       bool finds_near) {
  auto matches = expr.Copy();
  ReplaceShape(matches, column);
  if (negated) {
    auto others = std::make_unique<duckdb::BoundOperatorExpression>(
      ExpressionType::OPERATOR_NOT, duckdb::LogicalType::BOOLEAN);
    others->GetChildrenMutable().push_back(std::move(matches));
    matches = std::move(others);
  }
  if (finds_near) {
    return matches;
  }
  return BoundComparisonExpression::Create(
    ExpressionType::COMPARE_DISTINCT_FROM, std::move(matches),
    std::make_unique<duckdb::BoundConstantExpression>(
      duckdb::Value::BOOLEAN(true)));
}

bool ReadsOnlyTheShape(const Expression& matches) {
  return !matches.IsVolatile() &&
         !duckdb::ExpressionIterator::AnyExpression<
           duckdb::BoundColumnRefExpression>(
           matches,
           [](const duckdb::BoundColumnRefExpression&) { return true; });
}

}  // namespace

bool IsGeoPredicate(const Expression& expr) {
  return PredicateOf(expr).has_value();
}

std::optional<bool> FindsNearShapes(const Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::OPERATOR_NOT) {
    const auto near = FindsNearShapes(
      *downCast<duckdb::BoundOperatorExpression>(expr).GetChildren()[0]);
    return near ? std::optional{!*near} : std::nullopt;
  }
  const auto predicate = PredicateOf(expr);
  return predicate ? std::optional{predicate->is_near_when_true} : std::nullopt;
}

bool ContainsGeoPredicate(const Expression& expr) {
  return IsGeoPredicate(expr) ||
         duckdb::ExpressionIterator::AnyChild(expr, ContainsGeoPredicate);
}

std::optional<absl::Status> TryGeoPredicate(BoolTarget filter,
                                            const FilterContext& ctx,
                                            const Expression& expr) {
  const auto predicate = PredicateOf(expr);
  if (!predicate) {
    return std::nullopt;
  }
  const auto& arguments = predicate->call.GetChildren();
  const auto first = FindShapeColumn(ctx, *arguments[0]);
  const auto column = first ? first : FindShapeColumn(ctx, *arguments[1]);
  if (!column) {
    return absl::InvalidArgumentError(
      "Expected an indexed shape as one of the first two arguments");
  }
  const bool about_boxes = IsAboutBoxes(predicate->kind.extent);
  if (about_boxes && !IsOnPlane(*arguments[0])) {
    return absl::UnimplementedError(
      "The index does not answer questions about boxes of geographies");
  }
  const bool finds_near = predicate->is_near_when_true != ctx.negated;
  auto matches = WantedRows(expr, *column, ctx.negated, finds_near);
  if (!ReadsOnlyTheShape(*matches)) {
    return absl::InvalidArgumentError(
      "Expected constants besides the indexed shape");
  }
  auto& geo = AddFilter<irs::GeoFilter>(
    finds_near ? filter : NegateScoped(filter, column->info));
  geo.SetBoost(ctx.boost);
  geo.SetScorer(&irs::ForceConstScore());
  SetField(geo, column->info, RefOf(column->info, irs::DictMember::Numbers));
  auto& options = *geo.mutable_options();
  if (finds_near || predicate->kind.is_flat) {
    const auto question = QuestionOf(ctx, *predicate, first.has_value());
    options.cells = CellsNear(*column, question);
    options.match_inside = MatchInside(*predicate, question, first.has_value());
  }
  if (!options.ChecksEveryRow()) {
    options.marks.append_range(options.cells->Marks());
    if (!finds_near || about_boxes) {
      options.marks.push_back(StoredCells::Mark::Empty);
    }
  }
  options.store_field_id = column->info.stored;
  options.check = std::make_shared<const GeoPredicateCheck>(
    ctx.client_context, column->shape.GetReturnType(), std::move(matches));
  return absl::OkStatus();
}

std::shared_ptr<const NearestSpec> NearestBy(const FilterContext& ctx,
                                             const Expression& distance,
                                             uint64_t rows, bool keeps_ties) {
  const auto* kind = FindGeoDistance(distance);
  if (!kind) {
    return nullptr;
  }
  const GeoPredicate predicate{
    .call = downCast<BoundFunctionExpression>(distance), .kind = *kind};
  const auto& arguments = predicate.call.GetChildren();
  const auto first = FindShapeColumn(ctx, *arguments[0]);
  const auto column = first ? first : FindShapeColumn(ctx, *arguments[1]);
  if (!column) {
    return nullptr;
  }
  auto from_shape =
    WantedRows(distance, *column, /*negated=*/false, /*finds_near=*/true);
  if (!ReadsOnlyTheShape(*from_shape)) {
    return nullptr;
  }
  const auto question = QuestionOf(ctx, predicate, first.has_value());
  auto cells = CellsNear(*column, question);
  if (!cells) {
    return nullptr;
  }
  constexpr double kOnPlane = 40;
  constexpr double kOnGlobe = 300;
  const bool on_plane = question.shape.type().id() == LogicalTypeId::GEOMETRY;
  auto nearest = std::make_shared<NearestSpec>();
  *nearest = {
    .field = column->info.field_id,
    .dict = RefOf(column->info, irs::DictMember::Numbers),
    .stored = column->info.stored,
    .stored_type = column->shape.GetReturnType(),
    .cells = std::move(cells),
    .unit =
      on_plane ? 1 : question.globe.ShortestPerRadian(*question.use_spheroid),
    .cost = on_plane ? kOnPlane : kOnGlobe,
    .distance = std::move(from_shape),
    .rows = rows,
    .keeps_ties = keeps_ties,
  };
  return nearest;
}

}  // namespace sdb::connector
