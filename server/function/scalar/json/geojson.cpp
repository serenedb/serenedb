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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geojson_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::CrsName;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using enum GeometryType;

GeometryType TypeNamed(std::string_view name) noexcept {
  const auto& names = irs::geo::kGeoJsonNames;
  const auto found = absl::c_find(names, name);
  return found == names.end()
           ? INVALID
           : GeometryType{static_cast<uint8_t>(found - names.begin())};
}

std::string_view ListOf(GeometryType type) noexcept {
  return type == GEOMETRYCOLLECTION ? "geometries" : "coordinates";
}

const JSONNode* Member(const JSONNode& value, std::string_view name,
                       JSONValueType type) {
  const auto* member =
    value.type == JSONValueType::OBJECT ? value.Get(name) : nullptr;
  return member && member->type == type ? member : nullptr;
}

bool HaveZ(const JSONNode& coordinates) {
  StackDepth::Check();
  if (coordinates.type != JSONValueType::ARRAY) {
    return false;
  }
  for (const auto& child : coordinates.Elements()) {
    if (child.IsNumber()) {
      return coordinates.size >= 3;
    }
    if (HaveZ(child)) {
      return true;
    }
  }
  return false;
}

bool HasZ(const JSONNode& shape) {
  StackDepth::Check();
  if (const auto* members = Member(shape, "geometries", JSONValueType::ARRAY)) {
    return absl::c_any_of(members->Elements(),
                          [](const JSONNode& member) { return HasZ(member); });
  }
  const auto* coordinates = Member(shape, "coordinates", JSONValueType::ARRAY);
  return coordinates && HaveZ(*coordinates);
}

}  // namespace

bool GeoJSONReader::IsShape(const JSONNode& value) {
  const auto* type = Member(value, "type", JSONValueType::STRING);
  const auto named = type ? TypeNamed(type->GetString()) : INVALID;
  return named != INVALID && Member(value, ListOf(named), JSONValueType::ARRAY);
}

std::optional<uint32_t> GeoJSONReader::SridOf(const JSONNode& value) {
  const auto* crs = Member(value, "crs", JSONValueType::OBJECT);
  const auto* properties =
    crs ? Member(*crs, "properties", JSONValueType::OBJECT) : nullptr;
  const auto* name =
    properties ? Member(*properties, "name", JSONValueType::STRING) : nullptr;
  if (!name) {
    return std::nullopt;
  }
  auto text = name->GetString();
  if (!absl::ConsumePrefix(&text, "urn:ogc:def:crs:")) {
    return CoordinateReferenceSystem{text}.GetSrid();
  }
  const std::vector<std::string_view> parts = absl::StrSplit(text, ':');
  return parts.size() == 3
           ? CoordinateReferenceSystem{absl::StrCat(parts[0], ":", parts[2])}
               .GetSrid()
           : 0;
}

bool GeoJSONReader::Fail(std::string_view message) {
  _error = absl::StrCat("Invalid GeoJSON: ", message);
  return false;
}

bool GeoJSONReader::Position(const JSONNode& position, std::string_view name) {
  if (position.type != JSONValueType::ARRAY || position.size < 2) {
    return Fail(
      absl::StrCat(name, " position must be an array of at least 2 numbers"));
  }
  irs::geo::Columns::Values vertex{};
  const size_t axes = duckdb::HasZ(_axes) ? 3 : 2;
  size_t axis = 0;
  for (const auto& number : position.Elements()) {
    if (axis == axes) {
      break;
    }
    if (!number.IsNumber()) {
      return Fail(absl::StrCat(name, " position must contain only numbers"));
    }
    vertex[axis++] = number.GetNumber();
  }
  _vertices.Add(vertex);
  return true;
}

bool GeoJSONReader::Positions(const JSONNode& positions,
                              std::string_view name) {
  if (positions.type != JSONValueType::ARRAY) {
    return Fail(absl::StrCat(name, " coordinates are nested too shallowly"));
  }
  _vertices.Clear();
  return absl::c_all_of(positions.Elements(), [&](const JSONNode& position) {
    return Position(position, name);
  });
}

bool GeoJSONReader::Lines(const JSONNode& lines, std::string_view name) {
  for (const auto& line : lines.Elements()) {
    if (!Positions(line, name)) {
      return false;
    }
    _writer.Part(_vertices.View());
  }
  return true;
}

bool GeoJSONReader::Shape(const JSONNode& value) {
  StackDepth::Check();
  if (value.type != JSONValueType::OBJECT) {
    return Fail("geometry must be an object");
  }
  const auto* type_name = Member(value, "type", JSONValueType::STRING);
  if (!type_name) {
    return Fail("geometry is missing a \"type\" string");
  }
  const auto name = type_name->GetString();
  const auto type = TypeNamed(name);
  if (type == INVALID) {
    return Fail(absl::StrCat("unknown geometry type \"", name, "\""));
  }
  const auto* list = Member(value, ListOf(type), JSONValueType::ARRAY);
  if (!list) {
    return Fail(absl::StrCat(name, " requires a \"", ListOf(type), "\" array"));
  }
  const GeometryShape shape{type, _axes};
  if (type == POINT && list->size == 0) {
    _writer.Empty(shape);
    return true;
  }
  _writer.Begin(shape, list->size);
  switch (type) {
    case POINT:
      _vertices.Clear();
      if (!Position(*list, name)) {
        return false;
      }
      _writer.Part(_vertices.View());
      break;
    case LINESTRING:
    case MULTIPOINT:
      if (!Positions(*list, name)) {
        return false;
      }
      _writer.Part(_vertices.View());
      break;
    case POLYGON:
    case MULTILINESTRING:
      if (!Lines(*list, name)) {
        return false;
      }
      break;
    case MULTIPOLYGON:
      for (const auto& polygon : list->Elements()) {
        if (polygon.type != JSONValueType::ARRAY) {
          return Fail(
            absl::StrCat(name, " coordinates are nested too shallowly"));
        }
        _writer.Begin({POLYGON, _axes}, polygon.size);
        if (!Lines(polygon, name)) {
          return false;
        }
        _writer.End();
      }
      break;
    default:
      if (!absl::c_all_of(list->Elements(), [&](const JSONNode& member) {
            return Shape(member);
          })) {
        return false;
      }
  }
  _writer.End();
  return true;
}

bool GeoJSONReader::Read(const JSONNode& value, Vector& target,
                         string_t& result, std::string& error) {
  _writer.Clear();
  _axes = HasZ(value) ? VertexType::XYZ : VertexType::XY;
  const auto& type = target.GetType();
  const auto srid = SridOf(value);
  const auto wanted = GeoType::GetCRS(type) ? GeoType::GetSrid(type)
                      : type.id() == LogicalTypeId::GEOGRAPHY
                        ? CoordinateReferenceSystem::kWgs84
                        : 0;
  const bool read =
    srid && *srid != 0 && wanted != 0 && *srid != wanted
      ? Fail(absl::StrCat("the coordinate reference system is EPSG:", *srid,
                          ", not EPSG:", wanted))
      : Shape(value);
  if (!read) {
    error = std::move(_error);
    return false;
  }
  auto& heap = StringVector::GetStringHeap(target);
  const auto shape = _writer.View();
  result = heap.AddBlob(shape.data(), shape.size());
  if (type.id() == LogicalTypeId::GEOGRAPHY) {
    result = irs::geo::OntoGlobe(result, heap);
  }
  return true;
}

namespace {

enum GeoJSONOption : int32_t {
  kWithBox = 1,
  kWithShortCrs = 2,
  kWithUrnCrs = 4,
  kWithCrsUnlessLonLat = 8,
};

std::optional<CrsName> CrsNameOf(int32_t options, uint32_t srid) noexcept {
  if (srid == 0) {
    return std::nullopt;
  }
  if ((options & kWithUrnCrs) != 0) {
    return CrsName::Urn;
  }
  const bool lon_lat = srid == CoordinateReferenceSystem::kWgs84;
  return (options & kWithShortCrs) != 0 ||
             ((options & kWithCrsUnlessLonLat) != 0 && !lon_lat)
           ? std::optional{CrsName::Short}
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
      if (const auto name = CrsNameOf(options, srid)) {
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
  GeoJSONReader reader;
  std::string error;
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& input) {
      const auto& root = JSONCommon::ReadBorrowedDocument(lstate.parser, input);
      string_t geometry;
      if (!reader.Read(root, result, geometry, error)) {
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
      srid = GeoJSONReader::SridOf(*root).value_or(srid);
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

}  // namespace

ScalarFunctionSet JSONFunctions::GetAsGeoJSONFunction() {
  ScalarFunctionSet set("st_asgeojson");
  set.AddFunction(
    ShapeAsGeoJSON("geom", LogicalType::GEOMETRY(), kWithCrsUnlessLonLat));
  set.AddFunction(ShapeAsGeoJSON("geog", LogicalType::GEOGRAPHY(), 0));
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
