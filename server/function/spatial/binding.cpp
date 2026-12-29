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

#include "server/function/spatial/binding.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cmath>
#include <utility>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

bool GlobeState::MayMeet(const irs::geo::Globe& globe,
                         const irs::geo::GeometryRow& left_row,
                         const irs::geo::GeometryRow& right_row,
                         double distance, bool use_spheroid) {
  const bool on_left = left.IsConstant();
  if (on_left == right.IsConstant() || !(distance >= 0)) {
    return true;
  }
  const auto& row = on_left ? right_row : left_row;
  if (!row.IsPoint()) {
    return true;
  }
  const auto point = PointOf(row);
  if (point.empty) {
    return true;
  }
  return Around(on_left ? left_row : right_row, globe, distance, use_spheroid)
    .MayHold({point.at[0], point.at[1]});
}

const irs::geo::GlobeSurroundings& GlobeState::Around(
  const irs::geo::GeometryRow& row, const irs::geo::Globe& globe,
  double farthest, bool use_spheroid) {
  auto& constant = left.IsConstant() ? left : right;
  const Asked asked{&constant, constant.Changes(), farthest, use_spheroid};
  if (asked != _asked) {
    _surroundings = {constant.Of(row), globe.ReachOf(farthest, use_spheroid)};
    _asked = asked;
  }
  return _surroundings;
}

ScalarFunctionSet AsOperator(ScalarFunctionSet functions) {
  functions.ApplyToFunctions(
    [](ScalarFunction& function) { function.GetSignature().SetTypeScoped(); });
  return functions;
}

ScalarFunction MakeGeoFunction(std::span<const GeoParameter> parameters,
                               LogicalType result, scalar_function_t execute,
                               bind_scalar_function_t bind) {
  ScalarFunction function({}, std::move(result), execute, bind);
  for (const auto& [name, type, value] : parameters) {
    function.GetSignature().AddParameter(name, type, value);
  }
  function.SetFallible();
  return function;
}

GeoParameter OriginParameter() {
  StringHeap heap;
  irs::geo::ShapeWriter writer{heap};
  return {"origin", LogicalType::GEOMETRY(),
          Value::GEO(writer.Point({0, 0}).AsView(), LogicalType::GEOMETRY())};
}

irs::geo::Spheroid SpheroidOf(const LogicalType& type) {
  const auto* crs = GeoType::IsGeo(type) ? GeoType::GetCRS(type) : nullptr;
  const auto [radius, inverse] =
    (crs ? *crs : CoordinateReferenceSystem::Wgs84()).GetEllipsoid();
  return {radius, inverse == 0 ? 0 : 1 / inverse};
}

namespace {

Value ConstantArgument(BindScalarFunctionInput& input, idx_t argument) {
  const auto& expression = *input.GetArguments()[argument];
  if (expression.HasParameter()) {
    throw ParameterNotResolvedException();
  }
  Value value;
  return expression.IsFoldable() &&
             ExpressionExecutor::TryEvaluateFoldable(input.GetClientContext(),
                                                     expression, value)
           ? value
           : Value{};
}

LogicalType WithSrid(const LogicalType& type, int64_t srid) {
  return srid <= 0 ? LogicalType{type.id()}
                   : GeoType::WithCRS(type.id(), absl::StrCat("EPSG:", srid));
}

}  // namespace

std::optional<int32_t> ConstantInteger(BindScalarFunctionInput& input,
                                       idx_t argument) {
  const auto value = ConstantArgument(input, argument);
  return value.IsNull() ? std::nullopt
                        : std::optional{value.GetValue<int32_t>()};
}

LogicalType GeometryOfSrid(int32_t srid) {
  return WithSrid(LogicalType::GEOMETRY(), srid);
}

std::unique_ptr<FunctionData> BindSrid(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  const auto srid = ConstantInteger(input, arguments.size() - 1);
  if (!srid) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The SRID of ", function.GetName().GetIdentifierName(),
              " must be a constant"));
  }
  if (GeoType::IsGeo(arguments[0]->GetReturnType())) {
    function.GetArguments()[0] = arguments[0]->GetReturnType();
  }
  function.SetReturnType(WithSrid(function.GetReturnType(), *srid));
  return nullptr;
}

std::unique_ptr<FunctionData> BindSridOfInput(
  BindScalarFunctionInput& input,
  absl::FunctionRef<std::optional<uint32_t>(std::string_view)> srid_of) {
  const auto value = ConstantArgument(input, 0);
  if (!value.IsNull()) {
    if (const auto srid = srid_of(StringValue::Get(value))) {
      auto& function = input.GetBoundFunction();
      function.SetReturnType(WithSrid(function.GetReturnType(), *srid));
    }
  }
  return nullptr;
}

std::unique_ptr<FunctionData> BindSridOfInput(BindScalarFunctionInput& input) {
  return BindSridOfInput(input, irs::geo::SridOf);
}

void RequireLonLat(const string_t& input) {
  if (irs::geo::HasProjectedSrid(input.AsView())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(irs::geo::kOnlyLonLat));
  }
}

std::unique_ptr<FunctionData> GlobeData::Bind(BindScalarFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<GlobeData>(
    irs::geo::Globe{SpheroidOf(input.GetArguments()[0]->GetReturnType())});
}

const irs::geo::Globe& GlobeData::Get(const ExpressionState& state) {
  return downCast<GlobeData>(
           *downCast<BoundFunctionExpression>(state.expr).BindInfo())
    .globe;
}

namespace {

struct BoxOperands {
  const BaseStatistics& column;
  GeometryExtent constant;
  bool column_is_first;
};

std::optional<BoxOperands> OperandsOf(
  const FunctionStatisticsPruneInput& input) {
  const auto& children = input.function.GetChildren();
  const bool first_is_constant =
    children[0]->GetExpressionType() == ExpressionType::VALUE_CONSTANT;
  const bool second_is_constant =
    children[1]->GetExpressionType() == ExpressionType::VALUE_CONSTANT;
  if (first_is_constant == second_is_constant) {
    return std::nullopt;
  }
  const auto* column = input.ChildStats(first_is_constant ? 1 : 0);
  const auto* constant = input.ChildStats(first_is_constant ? 0 : 1);
  const auto has_box = [](const BaseStatistics* stats) {
    return stats && stats->GetStatsType() == StatisticsType::GEOMETRY_STATS;
  };
  if (!has_box(column) || !has_box(constant)) {
    return std::nullopt;
  }
  return BoxOperands{.column = *column,
                     .constant = GeometryStats::GetExtent(*constant),
                     .column_is_first = second_is_constant};
}

GeometryExtent Grown(GeometryExtent extent, double distance,
                     GeometryModel model) {
  if (model == GeometryModel::PLANE) {
    extent.x_min -= distance;
    extent.x_max += distance;
    extent.y_min -= distance;
    extent.y_max += distance;
    return extent;
  }
  using irs::geo::kPole;
  using irs::geo::kRadian;
  constexpr double kShortestRadius = 6.3e6;
  const auto turn = distance / kShortestRadius;
  const auto degrees = turn / kRadian;
  const auto highest = std::max(std::abs(extent.y_min), std::abs(extent.y_max));
  const auto sideways = std::sin(turn) / std::cos(highest * kRadian);
  if (highest + degrees >= kPole || !(sideways < 1)) {
    extent.SetLongitudes(irs::geo::Longitudes::All());
  } else {
    const auto width = std::asin(sideways) / kRadian;
    const irs::geo::Longitudes longitudes{extent.x_min, extent.x_max};
    if (longitudes.Width() + 2 * width >= irs::geo::kFullCircle) {
      extent.SetLongitudes(irs::geo::Longitudes::All());
    } else {
      const auto wrap = [](double longitude) {
        return std::remainder(longitude, irs::geo::kFullCircle);
      };
      extent.x_min = wrap(extent.x_min - width);
      extent.x_max = wrap(extent.x_max + width);
    }
  }
  extent.y_min = std::max(extent.y_min - degrees, -kPole);
  extent.y_max = std::min(extent.y_max + degrees, kPole);
  return extent;
}

FilterPropagateResult PruneColumn(const BaseStatistics& column,
                                  const GeometryExtent& constant,
                                  bool column_covers) {
  if (!column.CanHaveNoNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  const auto& extent = GeometryStats::GetExtent(column);
  const auto model = ModelOf(column.GetType());
  const bool possible = column_covers && extent.HasXY() && constant.HasXY()
                          ? extent.ContainsXY(constant, model)
                          : extent.IntersectsXY(constant, model);
  return possible ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                  : FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

}  // namespace

FilterPropagateResult PruneByBoxes(const FunctionStatisticsPruneInput& input,
                                   BoxRule rule) {
  const auto operands = OperandsOf(input);
  if (!operands) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const auto& [column, constant, column_is_first] = *operands;
  if (constant.IsEmptyXY()) {
    return rule == BoxRule::Same ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                                 : FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  const bool column_covers =
    rule == BoxRule::Same ||
    rule == (column_is_first ? BoxRule::FirstCovers : BoxRule::SecondCovers);
  return PruneColumn(column, constant, column_covers);
}

FilterPropagateResult PruneByBoxOperator(
  const FunctionStatisticsPruneInput& input, BoxRule rule) {
  const auto operands = OperandsOf(input);
  if (!operands || operands->constant.IsEmptyXY()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const bool column_is_covered =
    rule ==
    (operands->column_is_first ? BoxRule::SecondCovers : BoxRule::FirstCovers);
  if (column_is_covered &&
      GeometryStats::GetFlags(operands->column).HasEmptyGeometry()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return PruneByBoxes(input, rule);
}

double RoundedMeters(double meters) noexcept {
  constexpr double kPerMeter = 1e8;
  return std::round(meters * kPerMeter) / kPerMeter;
}

std::optional<double> FarthestWithin(double limit, bool inclusive,
                                     bool rounded) noexcept {
  constexpr double kMost = 1e15;
  if (!(limit <= kMost)) {
    return std::nullopt;
  }
  if (!inclusive) {
    limit = std::nextafter(limit, -1.0);
  }
  if (!(limit >= 0)) {
    return std::nullopt;
  }
  if (!rounded) {
    return limit;
  }
  constexpr double kMostRounded = 4e7;
  if (limit >= kMostRounded) {
    return kMostRounded;
  }
  constexpr double kStep = 1e-8;
  auto farthest = RoundedMeters(limit) + kStep / 2;
  while (RoundedMeters(farthest - kStep) > limit) {
    farthest -= kStep;
  }
  while (RoundedMeters(farthest) > limit) {
    farthest = std::nextafter(farthest, 0.0);
  }
  for (auto next = farthest; RoundedMeters(next) <= limit;
       next = std::nextafter(next, kMostRounded)) {
    farthest = next;
  }
  return farthest;
}

std::optional<double> ConstantDistance(
  const BoundFunctionExpression& function) {
  const auto& children = function.GetChildren();
  if (children.size() < 3 ||
      children[2]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return std::nullopt;
  }
  const auto& value =
    downCast<BoundConstantExpression>(*children[2]).GetValue();
  return value.IsNull() ? std::nullopt
                        : std::optional{value.GetValue<double>()};
}

FilterPropagateResult PruneByDistance(
  const FunctionStatisticsPruneInput& input) {
  const auto distance = ConstantDistance(input.function);
  const auto operands = OperandsOf(input);
  if (!distance || !(*distance >= 0) || !operands) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const auto& [column, constant, _] = *operands;
  if (constant.IsEmptyXY()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  if (!constant.HasXY()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return PruneColumn(column,
                     Grown(constant, *distance, ModelOf(column.GetType())),
                     /*column_covers=*/false);
}

}  // namespace duckdb
