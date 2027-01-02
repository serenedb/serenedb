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

#include <utility>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/spatial/statistics.hpp"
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

ScalarFunctionSet Overloads(std::vector<ScalarFunction> functions) {
  ScalarFunctionSet set;
  for (auto& function : functions) {
    set.AddFunction(std::move(function));
  }
  return set;
}

void AddParameters(FunctionSignature& signature,
                   std::vector<GeoParameter> parameters) {
  for (auto& [name, type, value] : parameters) {
    signature.AddParameter(name, std::move(type), std::move(value));
  }
}

ScalarFunction MakeGeoFunction(GeometryAxes reads,
                               std::vector<GeoParameter> parameters,
                               LogicalType result, scalar_function_t execute,
                               const GeoTraits& traits) {
  constexpr bind_scalar_function_t kKeepsSystem = GeoTypes::PropagateCRS;
  const auto bind = traits.pairs && traits.bind == kKeepsSystem
                      ? PairData::Bind
                      : traits.bind;
  ScalarFunction function({}, std::move(result), execute, bind);
  AddParameters(function.GetSignature(), std::move(parameters));
  function.SetReadAxes(reads);
  function.SetErrorMode(traits.never_fails
                          ? FunctionErrors::CANNOT_ERROR
                          : FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  if (traits.takes_null) {
    function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  }
  if (traits.state) {
    function.SetInitStateCallback(traits.state);
  }
  if (traits.statistics) {
    function.SetStatisticsCallback(traits.statistics);
  }
  if (const auto* const pairs = traits.pairs) {
    function.SetPairRule(pairs);
    if (pairs->answer == irs::geo::PairRule::Answer::Distance) {
      function.SetStatisticsCallback(DistanceStatistics);
    } else {
      function.SetFilterPruneCallback(PruneByPairs);
    }
  }
  return function;
}

GeoParameter Text(std::string_view name,
                  std::optional<std::string_view> value) {
  return {name, LogicalType::VARCHAR,
          value.transform(
            [](std::string_view text) { return Value{std::string{text}}; })};
}

GeoParameter OriginParameter() {
  StringHeap heap;
  irs::geo::ShapeWriter writer{heap};
  return {"origin", LogicalType::GEOMETRY(),
          Value::GEO(writer.Point(irs::geo::Point{0, 0}).AsView(),
                     LogicalType::GEOMETRY())};
}

void RequireType(const irs::geo::GeometryRow& row, GeometryType type,
                 std::string_view function) {
  if (const auto own = row.Shape().type; own != type) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes a ", CamelNameOf(type),
                            ", not a ", CamelNameOf(own)));
  }
}

void RequireLines(const irs::geo::GeometryRow& row, std::string_view function) {
  using enum GeometryType;
  if (const auto own = row.Shape().type;
      own != LINESTRING && own != MULTILINESTRING) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " takes a ", CamelNameOf(LINESTRING), " or ",
              CamelNameOf(MULTILINESTRING), ", not a ", CamelNameOf(own)));
  }
}

irs::geo::Vertex RequirePoint(const irs::geo::GeometryRow& row,
                              std::string_view function) {
  RequireType(row, GeometryType::POINT, function);
  return PointOf(row);
}

double RequireFraction(double fraction, std::string_view function) {
  if (!(fraction >= 0 && fraction <= 1)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " takes a fraction from 0 to 1, not ", fraction));
  }
  return fraction;
}

irs::geo::Spheroid SpheroidOf(const LogicalType& type) {
  const auto* crs = GeoType::IsGeo(type) ? GeoType::GetCRS(type) : nullptr;
  const auto [radius, inverse] =
    (crs ? *crs : CoordinateReferenceSystem::Wgs84()).GetEllipsoid();
  return {radius, inverse == 0 ? 0 : 1 / inverse};
}

Value ConstantArgument(BindScalarFunctionInput& input, idx_t argument) {
  const auto& expression = *input.GetArguments()[argument];
  if (expression.HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  Value value;
  return expression.IsFoldable() &&
             ExpressionExecutor::TryEvaluateFoldable(input.GetClientContext(),
                                                     expression, value)
           ? value
           : Value{};
}

std::optional<int32_t> ConstantInteger(BindScalarFunctionInput& input,
                                       idx_t argument) {
  const auto value = ConstantArgument(input, argument);
  return value.IsNull() ? std::nullopt
                        : std::optional{value.GetValue<int32_t>()};
}

std::unique_ptr<FunctionData> BindSrid(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  const auto& arguments = input.GetArguments();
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
  function.SetReturnType(GeoType::WithSrid(function.GetReturnType(), *srid));
  return nullptr;
}

std::unique_ptr<FunctionData> BindSridOfInput(
  BindScalarFunctionInput& input,
  absl::FunctionRef<std::optional<uint32_t>(std::string_view)> srid_of) {
  const auto value = ConstantArgument(input, 0);
  if (!value.IsNull()) {
    if (const auto srid = srid_of(StringValue::Get(value))) {
      auto& function = input.GetBoundFunction();
      function.SetReturnType(
        GeoType::WithSrid(function.GetReturnType(), *srid));
    }
  }
  return nullptr;
}

std::unique_ptr<FunctionData> BindSridOfInput(BindScalarFunctionInput& input) {
  return BindSridOfInput(input, Geometry::SridOf);
}

std::unique_ptr<FunctionData> PairData::Bind(BindScalarFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<PairData>();
}

std::unique_ptr<FunctionData> GlobeData::Bind(BindScalarFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<GlobeData>(
    irs::geo::Globe{SpheroidOf(input.GetArguments()[0]->GetReturnType())});
}

SharedShapes* SharedShapesOf(const BoundFunctionExpression& pairs) {
  const auto& data = pairs.BindInfo();
  return data && pairs.Function().GetPairRule()
           ? downCast<PairData>(*data).shapes.get()
           : nullptr;
}

const irs::geo::Globe& GlobeData::Get(const ExpressionState& state) {
  return downCast<GlobeData>(
           *downCast<BoundFunctionExpression>(state.expr).BindInfo())
    .globe;
}

}  // namespace duckdb
