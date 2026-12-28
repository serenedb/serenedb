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

#include "server/function/spatial/transforms.hpp"

#include <absl/strings/str_cat.h>

#include <cmath>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/edit.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Columns;
using irs::geo::ProjectionSpec;

constexpr std::string_view kName = "ST_Transform";

struct TransformData final : FunctionData {
  TransformData(const Reprojection& reprojection, std::string key)
    : reprojection{reprojection}, key{std::move(key)} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<TransformData>(*this);
  }

  bool Equals(const FunctionData& other) const final {
    return key == downCast<TransformData>(other).key;
  }

  Reprojection reprojection;
  std::string key;
};

struct Transformed : Editing {
  irs::geo::Vertices Vertices(GeometryShape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    columns.Clear();
    columns.Add(vertices);
    reprojection.Apply(vertices, columns.Axis(0), columns.Axis(1), kName);
    return columns.View();
  }

  Columns& columns;
  const Reprojection& reprojection;
};

void Transform(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& data = downCast<TransformData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  Columns columns;
  EditShapes<>(args, result, [&](irs::geo::ShapeWriter&) {
    return Transformed{.columns = columns, .reprojection = data.reprojection};
  });
}

ProjectionSpec SpecOf(const std::string& text) {
  if (const auto spec = ProjectionSpec::Parse(text)) {
    return *spec;
  }
  const CoordinateReferenceSystem system{text};
  if (system.GetSrid() == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(kName, " doesn't know the coordinate system \"", text, "\""));
  }
  return ProjectionOf(system.GetSrid(), kName);
}

std::string ConstantText(BindScalarFunctionInput& input, idx_t argument) {
  return StringValue::Get(input.GetNonNullConstant(argument));
}

template<bool FromText, bool ToText>
std::unique_ptr<FunctionData> BindTransform(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  const auto& type = input.GetArguments()[0]->GetReturnType();
  if (GeoType::IsGeo(type)) {
    function.GetArguments()[0] = type;
  }
  const idx_t last = FromText ? 2 : 1;
  std::string key;
  const auto from = [&] {
    if constexpr (FromText) {
      key = ConstantText(input, 1);
      return SpecOf(key);
    } else {
      const auto srid = GeoType::GetSrid(type);
      key = absl::StrCat(srid);
      return ProjectionOf(srid, kName);
    }
  }();
  const auto to = [&] {
    if constexpr (ToText) {
      const auto text = ConstantText(input, last);
      absl::StrAppend(&key, "|", text);
      return SpecOf(text);
    } else {
      const auto srid = input.GetNonNullConstant(last).GetValue<int32_t>();
      absl::StrAppend(&key, "|", srid);
      if (srid <= 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(kName, " takes an SRID above 0, not ", srid));
      }
      function.SetReturnType(GeometryOfSrid(srid));
      return ProjectionOf(static_cast<uint32_t>(srid), kName);
    }
  }();
  return std::make_unique<TransformData>(Reprojection{from, to},
                                         std::move(key));
}

template<bool FromText, bool ToText>
ScalarFunction OfSystems() {
  std::vector<GeoParameter> parameters{{"geom", LogicalType::GEOMETRY()}};
  if (FromText) {
    parameters.push_back({"from_proj", LogicalType::VARCHAR});
  }
  parameters.push_back(ToText ? GeoParameter{"to_proj", LogicalType::VARCHAR}
                              : GeoParameter{"to_srid", LogicalType::INTEGER});
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), Transform,
                         BindTransform<FromText, ToText>);
}

}  // namespace

ProjectionSpec ProjectionOf(uint32_t srid, std::string_view function) {
  if (srid == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " needs to know the coordinate system of its input"),
      ERR_HINT("ST_SetSRID sets it."));
  }
  const auto spec = ProjectionSpec::OfSrid(srid);
  if (!spec) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(function, " doesn't know the coordinate system ", srid),
      ERR_HINT("ST_Transform also takes PROJ strings such as '+proj=utm "
               "+zone=33 +datum=WGS84'."));
  }
  return *spec;
}

void Reprojection::Apply(const irs::geo::Vertices& vertices, double* xs,
                         double* ys, std::string_view function) const {
  const auto count = vertices.size();
  _from.ToLonLat(xs, ys, count);
  _to.FromLonLat(xs, ys, count);
  for (idx_t at = 0; at != count; ++at) {
    if (std::isfinite(xs[at] + ys[at])) {
      continue;
    }
    const auto x = vertices.X(at);
    const auto y = vertices.Y(at);
    if (!std::isnan(x) && !std::isnan(y)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG(function, ": (", x, " ", y,
                              ") lies outside of the coordinate system"));
    }
    xs[at] = std::numeric_limits<double>::quiet_NaN();
    ys[at] = xs[at];
  }
}

ScalarFunctionSet StTransformFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfSystems<false, false>());
  set.AddFunction(OfSystems<false, true>());
  set.AddFunction(OfSystems<true, true>());
  set.AddFunction(OfSystems<true, false>());
  return set;
}

}  // namespace duckdb
