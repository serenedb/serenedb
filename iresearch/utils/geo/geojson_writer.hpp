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

#pragma once

#include <array>
#include <cmath>
#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_text.hpp"

namespace irs::geo {

inline constexpr std::array<std::string_view, 8> kGeoJsonNames{
  "",           "Point",           "LineString",   "Polygon",
  "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection"};

void AppendCrs(uint32_t srid, duckdb::CoordinateReferenceSystem::NameForm form,
               std::string& out);
bool AppendBox(const GeometryRow& row, int decimals, std::string& out);

[[noreturn]] void ThrowNotJson(double value);

template<typename Text>
class GeoJsonSink {
 public:
  GeoJsonSink(Text& text, int decimals, std::string_view members) noexcept
    : _text{text}, _members{members}, _decimals{decimals} {}

  void Begin(duckdb::GeometryShape shape, uint32_t) {
    _text.Reserve(kTagSize + _members.size());
    auto* at = _text.At();
    bool named = true;
    if (!_levels.empty()) {
      auto& parent = _levels.back();
      at = Separate(at, parent.first);
      named = parent.type == duckdb::GeometryType::GEOMETRYCOLLECTION;
    }
    if (named) {
      at = Put(at, R"({"type":")");
      at = Put(at, kGeoJsonNames[static_cast<size_t>(shape.type)]);
      at = Put(at, R"(",)");
      at = Put(at, _members);
      _members = {};
      at = Put(at, shape.type == duckdb::GeometryType::GEOMETRYCOLLECTION
                     ? R"("geometries":)"
                     : R"("coordinates":)");
    }
    const bool list = shape.type != duckdb::GeometryType::POINT &&
                      shape.type != duckdb::GeometryType::LINESTRING;
    *at = '[';
    _text.MoveTo(at + list);
    _levels.push_back(
      {.type = shape.type, .first = true, .named = named, .list = list});
  }

  void Part(const Vertices& vertices) {
    auto& level = _levels.back();
    const auto count = vertices.size();
    _text.Reserve(duckdb::NumberText::SLACK * (count * kAxes + 1));
    auto* at = _text.At();
    switch (level.type) {
      case duckdb::GeometryType::POINT:
        at = vertices.IsEmpty(0) ? Put(at, "[]") : Position(at, vertices, 0);
        break;
      case duckdb::GeometryType::LINESTRING:
        at = Positions(at, vertices);
        break;
      case duckdb::GeometryType::MULTIPOINT:
        at = Members(at, vertices);
        break;
      default:
        at = Positions(Separate(at, level.first), vertices);
    }
    _text.MoveTo(at);
  }

  void End() {
    const auto& level = _levels.back();
    _text.Reserve(2);
    auto* at = _text.At();
    *at = ']';
    at += level.list;
    *at = '}';
    _text.MoveTo(at + level.named);
    _levels.pop_back();
  }

 private:
  static constexpr size_t kTagSize = 64;
  static constexpr size_t kPositionAxes = 3;

  struct Level {
    duckdb::GeometryType type;
    bool first;
    bool named;
    bool list;
  };

  char* Position(char* at, const Vertices& vertices,
                 duckdb::idx_t vertex) const {
    *at++ = '[';
    for (size_t axis = 0; axis != kPositionAxes; ++axis) {
      if (vertices.Has(axis)) {
        const auto value = vertices.At(axis, vertex);
        if (!std::isfinite(value)) [[unlikely]] {
          ThrowNotJson(value);
        }
        *at = ',';
        at =
          duckdb::NumberText::WriteRounded(value, _decimals, at + (axis != 0));
      }
    }
    *at++ = ']';
    return at;
  }

  char* Members(char* at, const Vertices& points) const {
    char* const begin = at;
    bool all_empty = true;
    for (duckdb::idx_t point = 0; point != points.size(); ++point) {
      *at = ',';
      at += point != 0;
      if (points.IsEmpty(point)) {
        at = Put(at, "[]");
      } else {
        at = Position(at, points, point);
        all_empty = false;
      }
    }
    return all_empty ? begin : at;
  }

  char* Positions(char* at, const Vertices& vertices) const {
    *at++ = '[';
    for (duckdb::idx_t vertex = 0; vertex != vertices.size(); ++vertex) {
      *at = ',';
      at = Position(at + (vertex != 0), vertices, vertex);
    }
    *at++ = ']';
    return at;
  }

  Text& _text;
  std::string_view _members;
  absl::InlinedVector<Level, 4> _levels;
  int _decimals;
};

}  // namespace irs::geo
