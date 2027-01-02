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
#include <limits>
#include <memory>
#include <optional>
#include <utility>

#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/geo_check.hpp"
#include "server/execution/index_scan/nearest.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/optimizer/read_axes.hpp"
#include "server/optimizer/shape_condition.hpp"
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
using sdb::optimizer::ShapeCondition;

bool IsShape(const Expression& expr) {
  return duckdb::GeoType::IsGeo(expr.GetReturnType());
}

bool IsOnPlane(const Expression& expr) {
  return expr.GetReturnType().id() == LogicalTypeId::GEOMETRY;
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
  duckdb::SharedShapes* shapes = nullptr;
  bool is_related = false;
  Extent extent = Extent::Shape;
  double farthest = 0;
  std::optional<Globe> globe;
  std::optional<bool> use_spheroid;
};

Question QuestionOf(const FilterContext& ctx, const ShapeCondition& condition,
                    bool column_is_first) {
  const auto& asked = column_is_first ? condition.Second() : condition.First();
  const auto& extent = condition.rule.extent;
  return {
    .shape = ConstantOf(ctx, asked).value_or(duckdb::Value{}),
    .shapes = duckdb::SharedShapesOf(*condition.call),
    .is_related = condition.rule.relation || condition.rule.pattern != 0,
    .extent = column_is_first ? extent : irs::geo::Mirrored(extent),
    .farthest = condition.farthest      ? NumberOf(ctx, *condition.farthest)
                : condition.IsOnGlobe() ? Globe::kTouching
                                        : 0,
    .globe = condition.OwnGlobe(),
    .use_spheroid = condition.UseSpheroid(),
  };
}

CellSearch::ptr CellsNear(const ShapeColumn& column, const Question& question) {
  if (question.shape.IsNull() || !(question.farthest >= 0) ||
      std::isinf(question.farthest) || !question.use_spheroid ||
      !question.globe) {
    return nullptr;
  }
  const duckdb::string_t blob{duckdb::StringValue::Get(question.shape)};
  const GeometryRow row{blob};
  auto* const shapes =
    question.extent == Extent::Shape ? question.shapes : nullptr;
  if (question.shape.type().id() == LogicalTypeId::GEOMETRY) {
    const auto prepared = [&] -> std::shared_ptr<const irs::geo::PlaneShape> {
      if (!shapes) {
        return nullptr;
      }
      if (!question.is_related) {
        return shapes->Get<irs::geo::PlaneShape>(blob);
      }
      const auto related = shapes->Get<irs::geo::RelateShape>(blob);
      return related ? std::shared_ptr<const irs::geo::PlaneShape>{related,
                                                                   &related
                                                                      ->Shape()}
                     : nullptr;
    }();
    return CellSearch::OnPlane(row, question.extent, question.farthest,
                               prepared);
  }
  const SearchReach reach{*question.globe, question.farthest,
                          *question.use_spheroid};
  const auto prepared =
    shapes ? shapes->Get<irs::geo::GlobeShape>(blob) : nullptr;
  return column.IsOnPlane()
           ? CellSearch::OnMapOfGlobe(row, question.extent, reach, prepared)
           : CellSearch::OnGlobe(row, question.extent, reach, prepared);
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
  return static_cast<bool>(ShapeCondition::Of(expr));
}

std::optional<bool> FindsNearShapes(const Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::OPERATOR_NOT) {
    const auto near = FindsNearShapes(
      *downCast<duckdb::BoundOperatorExpression>(expr).GetChildren()[0]);
    return near ? std::optional{!*near} : std::nullopt;
  }
  const auto condition = ShapeCondition::Of(expr);
  return condition ? std::optional{condition->is_near_when_true} : std::nullopt;
}

bool ContainsGeoPredicate(const Expression& expr) {
  return IsGeoPredicate(expr) ||
         duckdb::ExpressionIterator::AnyChild(expr, ContainsGeoPredicate);
}

std::optional<absl::Status> TryGeoPredicate(BoolTarget filter,
                                            const FilterContext& ctx,
                                            const Expression& expr) {
  const auto condition = ShapeCondition::Of(expr);
  if (!condition) {
    return std::nullopt;
  }
  const auto first = FindShapeColumn(ctx, condition->First());
  const auto column = first ? first : FindShapeColumn(ctx, condition->Second());
  if (!column) {
    return absl::InvalidArgumentError(
      "Expected an indexed shape as one of the first two arguments");
  }
  const bool about_boxes = condition->rule.IsAboutBoxes();
  if (about_boxes && condition->IsOnGlobe()) {
    return absl::UnimplementedError(
      "The index does not answer questions about boxes of geographies");
  }
  const bool finds_near = condition->is_near_when_true != ctx.negated;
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
  if (finds_near || condition->rule.is_flat) {
    const bool column_is_first = static_cast<bool>(first);
    const auto question = QuestionOf(ctx, *condition, column_is_first);
    options.cells = CellsNear(*column, question);
    options.match_inside = condition->HoldsInside(column_is_first) &&
                           !(condition->is_strict && question.farthest == 0);
  }
  if (!options.ChecksEveryRow()) {
    options.marks.append_range(options.cells->Marks());
    if (!finds_near || about_boxes) {
      options.marks.push_back(StoredCells::Mark::Empty);
    }
  }
  options.store_field_id = column->info.stored;
  options.check = std::make_shared<const GeoPredicateCheck>(
    ctx.client_context, std::move(matches), /*matches_null=*/!finds_near);
  return absl::OkStatus();
}

std::shared_ptr<const NearestSpec> NearestBy(const FilterContext& ctx,
                                             const Expression& distance,
                                             uint64_t rows, bool keeps_ties) {
  const auto measured = ShapeCondition::OfDistance(distance);
  if (!measured) {
    return nullptr;
  }
  const auto first = FindShapeColumn(ctx, measured->First());
  const auto column = first ? first : FindShapeColumn(ctx, measured->Second());
  if (!column) {
    return nullptr;
  }
  auto from_shape =
    WantedRows(distance, *column, /*negated=*/false, /*finds_near=*/true);
  if (!ReadsOnlyTheShape(*from_shape)) {
    return nullptr;
  }
  const auto question = QuestionOf(ctx, *measured, static_cast<bool>(first));
  auto cells = CellsNear(*column, question);
  if (!cells) {
    return nullptr;
  }
  constexpr double kOnPlane = 40;
  constexpr double kOnGlobe = 300;
  const bool on_plane = question.shape.type().id() == LogicalTypeId::GEOMETRY;
  const auto axes = optimizer::AxesReadBy(*from_shape);
  auto nearest = std::make_shared<NearestSpec>();
  *nearest = {
    .field = column->info.field_id,
    .dict = RefOf(column->info, irs::DictMember::Numbers),
    .stored = column->info.stored,
    .stored_type = column->shape.GetReturnType(),
    .cells = std::move(cells),
    .unit =
      on_plane ? 1 : question.globe->ShortestPerRadian(*question.use_spheroid),
    .cost = on_plane ? kOnPlane : kOnGlobe,
    .axes = axes,
    .distance = std::move(from_shape),
    .rows = rows,
    .keeps_ties = keeps_ties,
  };
  return nearest;
}

}  // namespace sdb::connector
