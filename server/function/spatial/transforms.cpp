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
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/coordinate_system_reader.hpp"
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
using irs::geo::Reprojection;

constexpr std::string_view kName = "ST_Transform";

Reprojection Between(const ProjectionSpec& from, const ProjectionSpec& to) {
  constexpr double kSameBody = 0.02;
  if (std::abs(from.datum.radius / to.datum.radius - 1) > kSameBody) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(kName, " can't change between the systems of two planets"));
  }
  return {from, to};
}

struct TransformData final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<TransformData>(*this);
  }

  bool Equals(const FunctionData& other) const final {
    const auto& data = downCast<TransformData>(other);
    return from_key == data.from_key && to_key == data.to_key;
  }

  std::optional<ProjectionSpec> from;
  std::optional<ProjectionSpec> to;
  std::optional<Reprojection> reprojection;
  std::string from_key;
  std::string to_key;
};

struct Transformed : VertexEditing {
  irs::geo::Vertices Vertices(GeometryShape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    Reproject(reprojection, vertices, columns, kName);
    return columns.View();
  }

  Columns& columns;
  const Reprojection& reprojection;
};

const TransformData& DataOf(const ExpressionState& state) {
  return downCast<TransformData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
}

void Transform(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& reprojection = *DataOf(state).reprojection;
  Columns columns;
  EditShapes<>(args, result, [&](irs::geo::ShapeWriter&) {
    return Transformed{.columns = columns, .reprojection = reprojection};
  });
}

ProjectionSpec SpecOf(std::string_view text) {
  if (const auto reference = CoordinateReferenceSystem::ParseReference(text);
      reference.srid != 0) {
    return ProjectionOf(reference.srid, kName);
  }
  if (const auto named = irs::geo::CoordinateSystem::Named(text)) {
    return ProjectionOf(named->Srid(), kName);
  }
  const auto system = irs::geo::ReadCoordinateSystem(text);
  if (!system || !system->spec) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(kName, " can't use the coordinate system \"", text,
              "\": ", system ? system->spec.error() : system.error()),
      ERR_HINT("It takes a name such as 'EPSG:32633', a PROJ string, WKT and "
               "PROJJSON."));
  }
  auto spec = *system->spec;
  if (spec.area == irs::geo::Area{}) {
    if (const auto known = system->Identify()) {
      spec.area = known->AreaOfUse();
    }
  }
  return spec;
}

ProjectionSpec SpecOf(int32_t srid) {
  if (srid <= 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(kName, " takes an SRID above 0, not ", srid));
  }
  return ProjectionOf(static_cast<uint32_t>(srid), kName);
}

ProjectionSpec SpecOf(const string_t& text) { return SpecOf(text.AsView()); }

struct RowSystems final : FunctionLocalState {
  struct Constant {};

  static uint32_t IdOf(Constant) noexcept { return 0; }
  static uint32_t IdOf(int32_t srid) noexcept {
    return static_cast<uint32_t>(srid);
  }
  uint32_t IdOf(const string_t& text) {
    constexpr uint32_t kText = uint32_t{1} << 31;
    const auto next = static_cast<uint32_t>(texts.size());
    return kText | texts.try_emplace(text.AsView(), next).first->second;
  }

  static ProjectionSpec SpecOfRow(const std::optional<ProjectionSpec>& known,
                                  const auto& row) {
    if constexpr (std::is_same_v<decltype(row), const Constant&>) {
      return *known;
    } else {
      return known ? *known : SpecOf(row);
    }
  }

  const Reprojection& Find(const TransformData& data, const auto& from,
                           const auto& to) {
    constexpr size_t kMost = 4096;
    if (known.size() == kMost) {
      known.clear();
      texts.clear();
    }
    const auto key = uint64_t{IdOf(from)} << 32 | IdOf(to);
    if (const auto* found = irs::FindIn(known, key)) {
      return *found;
    }
    return known
      .try_emplace(key,
                   Between(SpecOfRow(data.from, from), SpecOfRow(data.to, to)))
      .first->second;
  }

  irs::containers::NodeHashMap<uint64_t, Reprojection> known;
  irs::containers::FlatHashMap<std::string, uint32_t> texts;
};

template<bool FromText, typename To>
void TransformRows(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& data = DataOf(state);
  auto& systems =
    downCast<RowSystems>(*ExecuteFunctionState::GetFunctionState(state));
  Columns columns;
  const auto edit = [&](const auto& from, const To& to) {
    return Transformed{.columns = columns,
                       .reprojection = systems.Find(data, from, to)};
  };
  if constexpr (FromText) {
    EditShapes<string_t, To>(args, result,
                             [&](irs::geo::ShapeWriter&, const string_t& from,
                                 const To& to) { return edit(from, to); });
  } else {
    EditShapes<To>(args, result, [&](irs::geo::ShapeWriter&, const To& to) {
      return edit(RowSystems::Constant{}, to);
    });
  }
}

std::optional<Value> ConstantSystem(BindScalarFunctionInput& input,
                                    idx_t argument) {
  const auto& expression = *input.GetArguments()[argument];
  if (!expression.IsFoldable() && !expression.HasParameter()) {
    return std::nullopt;
  }
  auto value = input.GetConstant(argument);
  return value.IsNull() ? std::nullopt : std::optional{std::move(value)};
}

template<bool FromText, bool ToText>
std::unique_ptr<FunctionData> BindTransform(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  const auto& type = input.GetArguments()[0]->GetReturnType();
  if (GeoType::IsGeo(type)) {
    function.GetArguments()[0] = type;
  }
  auto data = std::make_unique<TransformData>();
  if constexpr (FromText) {
    if (const auto text = ConstantSystem(input, 1)) {
      data->from_key = StringValue::Get(*text);
      data->from = SpecOf(std::string_view{data->from_key});
    }
  } else if (const auto* crs = GeoType::GetCRS(type);
             crs && crs->IsComplete()) {
    data->from_key = crs->GetDefinition();
    data->from = SpecOf(std::string_view{data->from_key});
  } else {
    data->from_key = absl::StrCat(GeoType::GetSrid(type));
    data->from = ProjectionOfInput(input, kName);
  }
  if (const auto to = ConstantSystem(input, FromText ? 2 : 1)) {
    if constexpr (ToText) {
      data->to_key = StringValue::Get(*to);
      data->to = SpecOf(std::string_view{data->to_key});
    } else {
      const auto srid = to->GetValue<int32_t>();
      data->to_key = absl::StrCat(srid);
      data->to = SpecOf(srid);
      function.SetReturnType(GeometryOfSrid(srid));
    }
  }
  if (data->from && data->to) {
    data->reprojection = Between(*data->from, *data->to);
  } else {
    function.SetFunctionCallback(
      TransformRows<FromText, std::conditional_t<ToText, string_t, int32_t>>);
    function.SetInitStateCallback(InitGeoState<RowSystems>);
  }
  return data;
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
  const auto system = irs::geo::CoordinateSystem::Find(srid);
  const auto spec = system ? system->Spec() : std::nullopt;
  if (!spec) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " doesn't know the coordinate system ", srid),
      ERR_HINT("ST_Transform also takes PROJ strings such as '+proj=utm "
               "+zone=33 +datum=WGS84'."));
  }
  return *spec;
}

ProjectionSpec ProjectionOfInput(const BindScalarFunctionInput& input,
                                 std::string_view function) {
  const auto& shape = *input.GetArguments()[0];
  const auto srid = GeoType::GetSrid(shape.GetReturnType());
  if (srid == 0 && shape.HasParameter()) {
    throw ParameterNotResolvedException{};
  }
  return ProjectionOf(srid, function);
}

void Reproject(const Reprojection& reprojection,
               const irs::geo::Vertices& vertices, Columns& into,
               std::string_view function) {
  constexpr size_t kZ = 2;
  into.Clear();
  into.Add(vertices);
  const auto count = vertices.size();
  auto* xs = into.Axis(0);
  auto* ys = into.Axis(1);
  reprojection.Apply(xs, ys, vertices.Has(kZ) ? into.Axis(kZ) : nullptr, count);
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
