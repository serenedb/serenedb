////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/spatial/spatial_settings.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<FunctionData> AxisOrder::Bind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();

  Value value;
  if (context.TryGetCurrentSetting(GeometryAlwaysXySetting::Name, value) &&
      !value.IsNull()) {
    return std::make_unique<AxisOrder>(value.GetValue<bool>());
  }

  context.WarnUser(absl::StrCat(
    "The '", input.GetBoundFunction().GetName().GetIdentifierName(),
    "' function is sensitive to the coordinate axis order of the input "
    "geometry.\n"
    "The current default for this function is to assume [LATITUDE, LONGITUDE] "
    "axis order.\n"
    "This is expected to change to [LONGITUDE, LATITUDE] in the future.\n "
    "Please explicitly set the 'geometry_always_xy' setting to avoid "
    "unexpected changes in behavior.\n"
    " * 'SET geometry_always_xy = true' to make this function assume all "
    "geometries are [LONGITUDE, "
    "LATITUDE]\n"
    " * 'SET geometry_always_xy = false' to keep the current behavior and make "
    "this warning go away."));
  return std::make_unique<AxisOrder>(false);
}

const AxisOrder& AxisOrder::Get(const ExpressionState& state) {
  return downCast<AxisOrder>(*downCast<BoundFunctionExpression>(state.expr)
    .BindInfo());
}

std::unique_ptr<FunctionData> AxisOrder::Copy() const {
  return std::make_unique<AxisOrder>(always_xy);
}

bool AxisOrder::Equals(const FunctionData& other) const {
  return always_xy == downCast<AxisOrder>(other).always_xy;
}

}  // namespace duckdb
