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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <cstddef>
#include <limits>
#include <system_error>
#include <utility>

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

void PlainGeoJson::SkipSpace() noexcept {
  while (_at != _end &&
         (*_at == ' ' || *_at == '\n' || *_at == '\t' || *_at == '\r')) {
    ++_at;
  }
}

bool PlainGeoJson::Take(char wanted) noexcept {
  SkipSpace();
  if (_at == _end || *_at != wanted) {
    return false;
  }
  ++_at;
  return true;
}

bool PlainGeoJson::Take(std::string_view wanted) noexcept {
  SkipSpace();
  if (!std::string_view{_at, _end}.starts_with(wanted)) {
    return false;
  }
  _at += wanted.size();
  return true;
}

bool PlainGeoJson::TakeType() noexcept {
  if (!Take('"')) {
    return false;
  }
  for (_type = POINT; _type != GEOMETRYCOLLECTION;
       _type = duckdb::GeometryType{
         static_cast<uint8_t>(std::to_underlying(_type) + 1)}) {
    const auto name = kGeoJsonNames[std::to_underlying(_type)];
    const std::string_view rest{_at, _end};
    if (rest.starts_with(name) && rest.size() > name.size() &&
        rest[name.size()] == '"') {
      _at += name.size() + 1;
      return true;
    }
  }
  return false;
}

bool PlainGeoJson::TakeNumber() {
  constexpr ptrdiff_t kSureDigits = 18;
  SkipSpace();
  double number;
  const auto [end, error] =
    fast_float::from_chars(_at, _end, number, fast_float::chars_format::json);
  if (error != std::errc{}) {
    return false;
  }
  if (number == 0 || end - _at > kSureDigits) {
    const std::string_view text{_at, end};
    if (text.find_first_of(".eE") == std::string_view::npos && text != "0") {
      return false;
    }
  }
  _numbers.push_back(number);
  _at = end;
  return true;
}

bool PlainGeoJson::TakePosition() {
  constexpr uint32_t kMostAxes = 3;
  const auto axes = TakeList([&] { return TakeNumber(); });
  if (axes < 2 || axes > kMostAxes || (_axes != 0 && _axes != axes)) {
    return false;
  }
  _axes = axes;
  return true;
}

template<typename Item>
uint32_t PlainGeoJson::TakeList(Item&& item) {
  if (!Take('[')) {
    return 0;
  }
  uint32_t items = 0;
  do {
    if (!item()) {
      return 0;
    }
    ++items;
  } while (Take(','));
  return Take(']') ? items : 0;
}

bool PlainGeoJson::TakePositions(uint32_t least, bool is_ring) {
  const auto first = _numbers.size();
  const auto positions = TakeList([&] { return TakePosition(); });
  if (positions < least) {
    return false;
  }
  _lines.push_back(positions);
  const auto* start = _numbers.data() + first;
  const auto* last = _numbers.data() + _numbers.size() - _axes;
  return !is_ring || (start[0] == last[0] && start[1] == last[1]);
}

bool PlainGeoJson::TakeLines(uint32_t least, bool is_ring) {
  const auto lines = TakeList([&] { return TakePositions(least, is_ring); });
  _polygons.push_back(lines);
  return lines != 0;
}

bool PlainGeoJson::Scan(std::string_view text) {
  if (!ScanFirst(text)) {
    return false;
  }
  SkipSpace();
  return _at == _end;
}

bool PlainGeoJson::ScanFirst(std::string_view text) {
  constexpr uint32_t kLeastOfLine = 2;
  constexpr uint32_t kLeastOfRing = 4;
  _at = text.data();
  _end = _at + text.size();
  _numbers.clear();
  _lines.clear();
  _polygons.clear();
  _axes = 0;
  const auto take_coordinates = [&] {
    switch (_type) {
      case POINT:
        return TakePosition();
      case MULTIPOINT:
        return TakePositions(1, /*is_ring=*/false);
      case LINESTRING:
        return TakePositions(kLeastOfLine, /*is_ring=*/false);
      case MULTILINESTRING:
        return TakeLines(kLeastOfLine, /*is_ring=*/false);
      case POLYGON:
        return TakeLines(kLeastOfRing, /*is_ring=*/true);
      default:
        return TakeList([&] {
                 return TakeLines(kLeastOfRing, /*is_ring=*/true);
               }) != 0;
    }
  };
  return Take('{') && Take(R"("type")") && Take(':') && TakeType() &&
         Take(',') && Take(R"("coordinates")") && Take(':') &&
         take_coordinates() && Take('}');
}

void PlainGeoJson::Write(ShapeWriter& writer) const {
  const auto axes =
    _axes == 3 ? duckdb::VertexType::XYZ : duckdb::VertexType::XY;
  const auto* at = _numbers.data();
  const auto part = [&](uint32_t vertices) {
    const auto axis = [&](uint32_t index) {
      return duckdb::const_data_ptr_cast(at + index);
    };
    writer.Part(Vertices{{axis(0), axis(1), _axes == 3 ? axis(2) : nullptr},
                         static_cast<uint32_t>(_axes * sizeof(double)),
                         vertices});
    at += size_t{vertices} * _axes;
  };
  const auto lines = static_cast<uint32_t>(_lines.size());
  switch (_type) {
    case POINT:
      writer.Begin({POINT, axes}, 1);
      part(1);
      break;
    case MULTIPOINT:
      writer.Begin({MULTIPOINT, axes}, _lines[0]);
      part(_lines[0]);
      break;
    case LINESTRING:
      writer.Begin({LINESTRING, axes}, 1);
      part(_lines[0]);
      break;
    case MULTIPOLYGON: {
      writer.Begin({MULTIPOLYGON, axes},
                   static_cast<uint32_t>(_polygons.size()));
      const auto* ring = _lines.data();
      for (const auto rings : _polygons) {
        writer.Begin({POLYGON, axes}, rings);
        std::for_each_n(ring, rings, part);
        writer.End();
        ring += rings;
      }
      break;
    }
    default:
      writer.Begin({_type, axes}, lines);
      absl::c_for_each(_lines, part);
  }
  writer.End();
}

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

bool GeoJsonReader::Points(const duckdb::JSONNode& points,
                           std::string_view name) {
  Columns::Values nowhere;
  nowhere.fill(std::numeric_limits<double>::quiet_NaN());
  _vertices.Clear();
  for (const auto& point : points.Elements()) {
    if (point.type == duckdb::JSONValueType::ARRAY && point.size == 0) {
      _vertices.Add(nowhere);
    } else if (!Position(point, name)) {
      return false;
    }
  }
  _writer.Part(_vertices.View());
  return true;
}

bool GeoJsonReader::Line(const duckdb::JSONNode& positions,
                         std::string_view name) {
  if (!Positions(positions, name)) {
    return false;
  }
  if (_vertices.size() == 1) {
    return Fail(absl::StrCat(name, " needs at least 2 positions in a line"));
  }
  _writer.Part(_vertices.View());
  return true;
}

bool GeoJsonReader::Ring(const duckdb::JSONNode& positions,
                         std::string_view name) {
  constexpr duckdb::idx_t kFewest = 4;
  if (!Positions(positions, name)) {
    return false;
  }
  const auto ring = _vertices.View();
  if (const auto size = ring.size(); size != 0) {
    if (size < kFewest) {
      return Fail(absl::StrCat(name, " needs at least ", kFewest,
                               " positions in a ring"));
    }
    if (ring.X(0) != ring.X(size - 1) || ring.Y(0) != ring.Y(size - 1)) {
      return Fail(absl::StrCat(name, " has a ring that isn't closed"));
    }
  }
  _writer.Part(ring);
  return true;
}

bool GeoJsonReader::Rings(const duckdb::JSONNode& rings,
                          std::string_view name) {
  return absl::c_all_of(rings.Elements(), [&](const duckdb::JSONNode& ring) {
    return Ring(ring, name);
  });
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
      if (!Line(*list, name)) {
        return false;
      }
      break;
    case MULTIPOINT:
      if (!Points(*list, name)) {
        return false;
      }
      break;
    case POLYGON:
      if (!Rings(*list, name)) {
        return false;
      }
      break;
    case MULTILINESTRING:
      if (!absl::c_all_of(list->Elements(), [&](const duckdb::JSONNode& line) {
            return Line(line, name);
          })) {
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
        if (!Rings(polygon, name)) {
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

void GeoJsonReader::TakePlain(duckdb::StringHeap& heap,
                              duckdb::string_t& result) {
  _writer.Clear();
  _plain.Write(_writer);
  const auto shape = _writer.View();
  result = heap.AddBlob(shape.data(), shape.size());
}

bool GeoJsonReader::ReadPlain(std::string_view text, duckdb::StringHeap& heap,
                              duckdb::string_t& result) {
  if (!_plain.Scan(text)) {
    return false;
  }
  TakePlain(heap, result);
  return true;
}

bool GeoJsonReader::ReadFirstPlain(std::string_view text,
                                   duckdb::StringHeap& heap,
                                   duckdb::string_t& result) {
  if (!_plain.ScanFirst(text)) {
    return false;
  }
  TakePlain(heap, result);
  return true;
}

bool GeoJsonReader::ReadText(std::string_view text, duckdb::StringHeap& heap,
                             duckdb::string_t& result, std::string& error) {
  if (ReadPlain(text, heap, result)) {
    return true;
  }
  duckdb::JSONParseError parse_error;
  const auto* value =
    _parser.ParseBorrowed(text.data(), text.size(), parse_error);
  if (!value) {
    Fail(parse_error.message);
    error = std::move(_error);
    return false;
  }
  return Read(*value, heap, result, error);
}

std::optional<uint32_t> GeoJsonReader::SridOfText(std::string_view text) {
  const bool may_have_crs =
    absl::StrContains(text, "crs") || absl::StrContains(text, '\\');
  if (!may_have_crs) {
    return std::nullopt;
  }
  duckdb::JSONTreeParser parser;
  duckdb::JSONParseError error;
  const auto* value = parser.ParseBorrowed(text.data(), text.size(), error);
  return value ? SridOf(*value) : std::nullopt;
}

}  // namespace irs::geo
