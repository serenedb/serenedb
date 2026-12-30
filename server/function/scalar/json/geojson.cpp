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

#include "server/function/scalar/json/geojson.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/types/cast/geo.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geojson_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

bool Fits(const LogicalType& type, uint32_t srid, StringHeap& heap,
          string_t& shape, std::string& error) {
  if (type.id() == LogicalTypeId::GEOGRAPHY &&
      !irs::geo::TryOntoGlobe(shape, heap, error)) {
    return false;
  }
  if (auto mismatch = MismatchOf(type, srid, shape)) {
    error = std::move(*mismatch);
    return false;
  }
  return true;
}

}  // namespace

bool ReadGeoJSON(irs::geo::GeoJsonReader& reader, const JSONNode& value,
                 Vector& target, string_t& result, std::string& error) {
  auto& heap = StringVector::GetStringHeap(target);
  return reader.Read(value, heap, result, error) &&
         Fits(target.GetType(),
              irs::geo::GeoJsonReader::SridOf(value).value_or(0), heap, result,
              error);
}

bool ReadFirstGeoJSON(irs::geo::GeoJsonReader& reader, std::string_view text,
                      Vector& target, string_t& result) {
  auto& heap = StringVector::GetStringHeap(target);
  std::string error;
  return reader.ReadFirstPlain(text, heap, result) &&
         Fits(target.GetType(), /*srid=*/0, heap, result, error);
}

bool ReadGeoJSON(irs::geo::GeoJsonReader& reader, JSONTreeParser& parser,
                 const string_t& text, Vector& target, string_t& result,
                 std::string& error) {
  auto& heap = StringVector::GetStringHeap(target);
  return reader.ReadPlain(text.AsView(), heap, result)
           ? Fits(target.GetType(), /*srid=*/0, heap, result, error)
           : ReadGeoJSON(reader, JSONCommon::ReadBorrowedDocument(parser, text),
                         target, result, error);
}

namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;

using CrsForm = CoordinateReferenceSystem::NameForm;

enum GeoJSONOption : int32_t {
  kWithBox = 1,
  kWithShortCrs = 2,
  kWithUrnCrs = 4,
  kWithCrsUnlessLonLat = 8,
};

std::optional<CrsForm> CrsFormOf(int32_t options, uint32_t srid) noexcept {
  if (srid == 0) {
    return std::nullopt;
  }
  if ((options & kWithUrnCrs) != 0) {
    return CrsForm::Urn;
  }
  const bool lon_lat = srid == CoordinateReferenceSystem::kWgs84;
  return (options & kWithShortCrs) != 0 ||
             ((options & kWithCrsUnlessLonLat) != 0 && !lon_lat)
           ? std::optional{CrsForm::Short}
           : std::nullopt;
}

void AsGeoJSON(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  const auto srid = GeoType::GetSrid(args.data[0].GetType());
  irs::geo::GrowingText text;
  std::string members;
  Evaluate<string_t, GeometryRow, int32_t, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t decimals, int32_t options) {
      decimals = std::max(decimals, 0);
      members.clear();
      if (const auto name = CrsFormOf(options, srid)) {
        irs::geo::AppendCrs(srid, *name, members);
        members.push_back(',');
      }
      if ((options & kWithBox) != 0 &&
          irs::geo::AppendBox(row, decimals, members)) {
        members.push_back(',');
      }
      row.Read(irs::geo::GeoJsonSink{text, decimals, members});
      return text.Finish(heap);
    });
}

void GeometryFromGeoJSON(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  irs::geo::GeoJsonReader reader;
  std::string error;
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& input) {
      string_t geometry;
      if (!ReadGeoJSON(reader, lstate.parser, input, result, geometry, error)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG(error));
      }
      return geometry;
    });
}

std::unique_ptr<FunctionData> BindGeometryFromGeoJSON(
  BindScalarFunctionInput& input) {
  uint32_t srid = CoordinateReferenceSystem::kWgs84;
  const auto& argument = *input.GetArguments()[0];
  Value value;
  if (argument.IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(input.GetClientContext(),
                                              argument, value) &&
      !value.IsNull()) {
    JSONTreeParser parser;
    JSONParseError error;
    const auto& text = StringValue::Get(value);
    if (const auto* root = parser.Parse(text.data(), text.size(), error)) {
      srid = irs::geo::GeoJsonReader::SridOf(*root).value_or(srid);
    }
  }
  input.GetBoundFunction().SetReturnType(
    GeometryOfSrid(static_cast<int32_t>(srid)));
  return nullptr;
}

ScalarFunction ShapeAsGeoJSON(const char* name, const LogicalType& type,
                              int32_t options) {
  constexpr int32_t kDecimals = 9;
  return MakeGeoFunction(
    std::array<GeoParameter, 3>{
      {{name, type},
       {"maxdecimaldigits", LogicalType::INTEGER, Value::INTEGER(kDecimals)},
       {"options", LogicalType::INTEGER, Value::INTEGER(options)}}},
    LogicalType::JSON(), AsGeoJSON, GeoTypes::PropagateCRS);
}

ScalarFunction TextAsGeoJSON(const LogicalType& type) {
  auto function = ShapeAsGeoJSON("geom", type, /*options=*/0);
  function.SetBindExpressionCallback([](FunctionBindExpressionInput& input) {
    auto& shape = input.children[0];
    const auto geometry = BoundCastExpression::WithSourceSrid(
      input.context, *shape, LogicalType::GEOMETRY());
    shape = BoundCastExpression::AddCastToType(input.context, std::move(shape),
                                               geometry);
    return BindBuiltinScalarExpression(input.context, "st_asgeojson",
                                       std::move(input.children));
  });
  return function;
}

}  // namespace

ScalarFunctionSet JSONFunctions::GetAsGeoJSONFunction() {
  ScalarFunctionSet set("st_asgeojson");
  set.AddFunction(
    ShapeAsGeoJSON("geom", LogicalType::GEOMETRY(), kWithCrsUnlessLonLat));
  set.AddFunction(ShapeAsGeoJSON("geog", LogicalType::GEOGRAPHY(), 0));
  set.AddFunction(TextAsGeoJSON(LogicalType::VARCHAR));
  set.AddFunction(TextAsGeoJSON(LogicalType::BLOB));
  set.AddFunction(GetRowAsGeoJSONFunction());
  return set;
}

ScalarFunctionSet JSONFunctions::GetGeomFromGeoJSONFunction() {
  ScalarFunctionSet set("st_geomfromgeojson");
  for (const auto& type :
       {LogicalType{LogicalType::VARCHAR}, LogicalType::JSON()}) {
    auto function = MakeGeoFunction(
      std::array<GeoParameter, 1>{{{"geojson", type}}}, LogicalType::GEOMETRY(),
      GeometryFromGeoJSON, BindGeometryFromGeoJSON);
    function.SetInitStateCallback(JSONFunctionLocalState::Init);
    set.AddFunction(std::move(function));
  }
  return set;
}

}  // namespace duckdb
