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

#include "iresearch/utils/geo/geojson_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/geo/geojson_writer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace irs::geo {
namespace {

using enum duckdb::GeometryType;

duckdb::GeometryType TypeNamed(std::string_view name) noexcept {
  const auto& names = kGeoJsonNames;
  const auto found = absl::c_find(names, name);
  return found == names.end()
           ? INVALID
           : duckdb::GeometryType{static_cast<uint8_t>(found - names.begin())};
}

std::string_view ListOf(duckdb::GeometryType type) noexcept {
  return type == GEOMETRYCOLLECTION ? "geometries" : "coordinates";
}

const duckdb::JSONNode* Member(const duckdb::JSONNode& value,
                               std::string_view name,
                               duckdb::JSONValueType type) {
  const auto* member =
    value.type == duckdb::JSONValueType::OBJECT ? value.Get(name) : nullptr;
  return member && member->type == type ? member : nullptr;
}

bool HaveZ(const duckdb::JSONNode& coordinates) {
  duckdb::StackDepth::Check();
  if (coordinates.type != duckdb::JSONValueType::ARRAY) {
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

bool HasZ(const duckdb::JSONNode& shape) {
  duckdb::StackDepth::Check();
  if (const auto* members =
        Member(shape, "geometries", duckdb::JSONValueType::ARRAY)) {
    return absl::c_any_of(
      members->Elements(),
      [](const duckdb::JSONNode& member) { return HasZ(member); });
  }
  const auto* coordinates =
    Member(shape, "coordinates", duckdb::JSONValueType::ARRAY);
  return coordinates && HaveZ(*coordinates);
}

}  // namespace

bool GeoJsonReader::IsShape(const duckdb::JSONNode& value) {
  const auto* type = Member(value, "type", duckdb::JSONValueType::STRING);
  const auto named = type ? TypeNamed(type->GetString()) : INVALID;
  return named != INVALID &&
         Member(value, ListOf(named), duckdb::JSONValueType::ARRAY);
}

std::optional<uint32_t> GeoJsonReader::SridOf(const duckdb::JSONNode& value) {
  const auto* crs = Member(value, "crs", duckdb::JSONValueType::OBJECT);
  const auto* properties =
    crs ? Member(*crs, "properties", duckdb::JSONValueType::OBJECT) : nullptr;
  const auto* name =
    properties ? Member(*properties, "name", duckdb::JSONValueType::STRING)
               : nullptr;
  if (!name) {
    return std::nullopt;
  }
  return duckdb::CoordinateReferenceSystem::ParseReference(name->GetString())
    .srid;
}

bool GeoJsonReader::Fail(std::string_view message) {
  _error = absl::StrCat("Invalid GeoJSON: ", message);
  return false;
}

bool GeoJsonReader::Position(const duckdb::JSONNode& position,
                             std::string_view name) {
  if (position.type != duckdb::JSONValueType::ARRAY || position.size < 2) {
    return Fail(
      absl::StrCat(name, " position must be an array of at least 2 numbers"));
  }
  Columns::Values vertex{};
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

bool GeoJsonReader::Positions(const duckdb::JSONNode& positions,
                              std::string_view name) {
  if (positions.type != duckdb::JSONValueType::ARRAY) {
    return Fail(absl::StrCat(name, " coordinates are nested too shallowly"));
  }
  _vertices.Clear();
  return absl::c_all_of(
    positions.Elements(),
    [&](const duckdb::JSONNode& position) { return Position(position, name); });
}

bool GeoJsonReader::Lines(const duckdb::JSONNode& lines,
                          std::string_view name) {
  for (const auto& line : lines.Elements()) {
    if (!Positions(line, name)) {
      return false;
    }
    _writer.Part(_vertices.View());
  }
  return true;
}

bool GeoJsonReader::Shape(const duckdb::JSONNode& value) {
  duckdb::StackDepth::Check();
  if (value.type != duckdb::JSONValueType::OBJECT) {
    return Fail("geometry must be an object");
  }
  const auto* type_name = Member(value, "type", duckdb::JSONValueType::STRING);
  if (!type_name) {
    return Fail("geometry is missing a \"type\" string");
  }
  const auto name = type_name->GetString();
  const auto type = TypeNamed(name);
  if (type == INVALID) {
    return Fail(absl::StrCat("unknown geometry type \"", name, "\""));
  }
  const auto* list = Member(value, ListOf(type), duckdb::JSONValueType::ARRAY);
  if (!list) {
    return Fail(absl::StrCat(name, " requires a \"", ListOf(type), "\" array"));
  }
  const duckdb::GeometryShape shape{type, _axes};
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
        if (polygon.type != duckdb::JSONValueType::ARRAY) {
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
      if (!absl::c_all_of(
            list->Elements(),
            [&](const duckdb::JSONNode& member) { return Shape(member); })) {
        return false;
      }
  }
  _writer.End();
  return true;
}

bool GeoJsonReader::Read(const duckdb::JSONNode& value,
                         duckdb::StringHeap& heap, duckdb::string_t& result,
                         std::string& error) {
  _writer.Clear();
  _axes = HasZ(value) ? duckdb::VertexType::XYZ : duckdb::VertexType::XY;
  if (!Shape(value)) {
    error = std::move(_error);
    return false;
  }
  const auto shape = _writer.View();
  result = heap.AddBlob(shape.data(), shape.size());
  return true;
}

bool GeoJsonReader::ReadText(std::string_view text, duckdb::StringHeap& heap,
                             duckdb::string_t& result, std::string& error) {
  duckdb::JSONTreeParser parser;
  duckdb::JSONParseError parse_error;
  const auto* value = parser.Parse(text.data(), text.size(), parse_error);
  if (!value) {
    Fail(parse_error.message);
    error = std::move(_error);
    return false;
  }
  return Read(*value, heap, result, error);
}

std::optional<uint32_t> GeoJsonReader::SridOfText(std::string_view text) {
  duckdb::JSONTreeParser parser;
  duckdb::JSONParseError error;
  const auto* value = parser.Parse(text.data(), text.size(), error);
  return value ? SridOf(*value) : std::nullopt;
}

}  // namespace irs::geo
