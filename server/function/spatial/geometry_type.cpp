////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>

#include <memory>
#include <optional>
#include <string_view>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/accessors.hpp"
#include "iresearch/utils/geo/boxes.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/statistics.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::PairRule;

constexpr auto kBoxesMeet =
  PairRule::OfBoxes(irs::geo::BoxRule::Meet, /*is_flat=*/true);

void BoxesMeet(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::BoxesIntersect(args.data[0], args.data[1], args.size(), result);
}

ScalarFunctionSet OfBoxesThatMeet(bind_scalar_function_t bind) {
  return ForEachGeoType([&](const LogicalType& type) {
    return MakeGeoFunction(
      kPlaneAxes, {{"geom1", type}, {"geom2", type}}, LogicalType::BOOLEAN,
      BoxesMeet, {.bind = bind, .pairs = &kBoxesMeet, .never_fails = true});
  });
}

Value SystemOf(const LogicalType& type) {
  const auto* const crs = GeoType::GetCRS(type);
  return crs ? Value{crs->GetDefinition()} : Value{LogicalTypeId::VARCHAR};
}

void SystemOfShapes(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(SystemOf(args.data[0].GetType()), count_t{args.size()});
}

std::unique_ptr<Expression> BindSystemOfType(
  FunctionBindExpressionInput& input) {
  const auto& type = input.children[0]->GetReturnType();
  return GeoType::IsGeo(type)
           ? std::make_unique<BoundConstantExpression>(SystemOf(type))
           : nullptr;
}

std::unique_ptr<FunctionData> BindSystem(BindScalarFunctionInput& input) {
  const auto system = input.GetConstant(1);
  if (system.IsNull()) {
    return nullptr;
  }
  const auto& text = StringValue::Get(system);
  const auto known = CoordinateReferenceSystem::Identify(text);
  auto& function = input.GetBoundFunction();
  function.SetReturnType(
    GeoType::WithCRS(function.GetReturnType(),
                     known ? *known : CoordinateReferenceSystem{text}));
  return nullptr;
}

void TakeSystem(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reinterpret(args.data[0]);
}

struct AxisData final : FunctionData {
  explicit AxisData(size_t axis) : axis{axis} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<AxisData>(axis);
  }

  bool Equals(const FunctionData& other) const final {
    return axis == downCast<AxisData>(other).axis;
  }

  size_t axis;
};

std::unique_ptr<FunctionData> BindAxis(BindScalarFunctionInput& input) {
  constexpr std::string_view kNames = "xyzm";
  const auto value = input.GetNonNullConstant(1);
  const auto& text = StringValue::Get(value);
  const auto axis = text.size() == 1 ? kNames.find(absl::ascii_tolower(text[0]))
                                     : std::string_view::npos;
  if (axis == std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("vertex_extract: invalid vertex argument '",
                            absl::AsciiStrToLower(text),
                            "', expected one of 'x', 'y', 'z', or 'm'"));
  }
  return std::make_unique<AxisData>(axis);
}

std::unique_ptr<BaseStatistics> StatisticsOfAxis(
  ClientContext&, FunctionStatisticsInput& input) {
  return OrdinateStatistics(input, downCast<AxisData>(*input.bind_data).axis,
                            OtherShapes::AreNull);
}

void ExtractAxis(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& data = downCast<AxisData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  irs::geo::OrdinatesOrNull(args.data[0], data.axis, args.size(), result);
}

}  // namespace

ScalarFunctionSet StIntersectsExtentFun::GetFunctions() {
  return OfBoxesThatMeet(GeoTypes::PropagateCRS);
}

ScalarFunctionSet ExtentsOverlapFun::GetFunctions() {
  return AsOperator(OfBoxesThatMeet(nullptr));
}

ScalarFunctionSet StCrsFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    auto function = MakeGeoFunction(kNoAxes, {{"geom", type}},
                                    LogicalType::VARCHAR, SystemOfShapes,
                                    {.never_fails = true, .takes_null = true});
    function.SetBindExpressionCallback(BindSystemOfType);
    return function;
  });
}

ScalarFunctionSet StSetcrsFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(kAllAxes, {{"geom", type}, Text("crs")}, type,
                           TakeSystem,
                           {.bind = BindSystem, .never_fails = true});
  });
}

ScalarFunctionSet VertexExtractFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(kAllAxes, {{"geom", type}, Text("coordinate")},
                           LogicalType::DOUBLE, ExtractAxis,
                           {.bind = BindAxis,
                            .statistics = StatisticsOfAxis,
                            .never_fails = true,
                            .takes_null = true});
  });
}

}  // namespace duckdb
