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

#include "iresearch/types/shape_input.hpp"

#include <absl/strings/str_cat.h>

#include <tuple>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/sphere.hpp"

namespace duckdb {

ShapeLimits::ShapeLimits(const LogicalType& type)
  : _shape{GeoType::GetShape(type)},
    _srid{GeoType::GetSrid(type)},
    _on_globe{type.id() == LogicalTypeId::GEOGRAPHY} {}

std::string ShapeLimits::FlawOf(const GeometryShape& shape) const {
  if (!_shape) {
    return {};
  }
  if (_shape->type != GeometryType::INVALID && shape.type != _shape->type) {
    return absl::StrCat("Geometry type (", GeoType::ShapeName({shape.type}),
                        ") does not match column type (",
                        GeoType::ShapeName({_shape->type}), ")");
  }
  for (const auto& [axis, has, wanted] :
       {std::tuple{"Z", HasZ(shape.vertex), HasZ(_shape->vertex)},
        std::tuple{"M", HasM(shape.vertex), HasM(_shape->vertex)}}) {
    if (has != wanted) {
      return has ? absl::StrCat("Geometry has ", axis,
                                " dimension but column does not")
                 : absl::StrCat("Column has ", axis,
                                " dimension but geometry does not");
    }
  }
  return {};
}

std::string ShapeLimits::FlawOf(uint32_t srid) const {
  if (srid == 0 || srid == _srid) {
    return {};
  }
  if (_on_globe && CoordinateReferenceSystem::IsProjected(srid)) {
    return std::string{irs::geo::kOnlyLonLat};
  }
  return _srid == 0
           ? std::string{}
           : absl::StrCat("Geometry SRID (", srid,
                          ") does not match column SRID (", _srid, ")");
}

std::string ShapeLimits::Fit(ParsedShape& parsed, StringHeap& heap) const {
  auto flaw = FlawOf(parsed.srid);
  if (!flaw.empty() ||
      (_on_globe && !irs::geo::TryOntoGlobe(parsed.shape, heap, flaw)) ||
      !_shape) {
    return flaw;
  }
  return FlawOf(irs::geo::ShapeOf(parsed.shape));
}

std::optional<string_t> ShapeInput::FromText(const string_t& text,
                                             StringHeap& heap) {
  if (text.GetSize() != 0 && *text.GetData() == '{') {
    return FromGeoJson(text, heap);
  }
  return Fit(Geometry::FromText(text, heap, _error), heap,
             ERRCODE_INVALID_TEXT_REPRESENTATION);
}

std::optional<string_t> ShapeInput::FromBinary(const string_t& wkb,
                                               StringHeap& heap) {
  return Fit(Geometry::FromBinary(wkb, heap, _broken, _error), heap,
             ERRCODE_INVALID_BINARY_REPRESENTATION);
}

std::optional<string_t> ShapeInput::FromGeoJson(const string_t& text,
                                                StringHeap& heap) {
  return Fit(GeoJson().ReadText(text.AsView(), heap, _error), heap,
             ERRCODE_INVALID_TEXT_REPRESENTATION);
}

std::optional<string_t> ShapeInput::FromGeoJson(const JSONNode& value,
                                                StringHeap& heap) {
  return Fit(GeoJson().Read(value, heap, _error), heap,
             ERRCODE_INVALID_TEXT_REPRESENTATION);
}

std::optional<string_t> ShapeInput::FromPlainGeoJson(std::string_view text,
                                                     StringHeap& heap) {
  return Fit(GeoJson().ReadFirstPlain(text, heap), heap,
             ERRCODE_INVALID_TEXT_REPRESENTATION);
}

void ShapeInput::ThrowError(QueryLocation text) const {
  if (text.IsValid() && _error.at) {
    text = QueryLocation{text.Start() + *_error.at, 0};
  }
  THROW_SQL_ERROR(ERR_CODE(_code), ERR_MSG(_error.message), CURSOR_POS(text));
}

std::optional<string_t> ShapeInput::Fit(std::optional<ParsedShape> parsed,
                                        StringHeap& heap, int code) {
  if (!parsed) {
    _code = code;
    return std::nullopt;
  }
  _srid = parsed->srid;
  if (auto flaw = _limits.Fit(*parsed, heap); !flaw.empty()) {
    _error = {std::move(flaw)};
    _code = ERRCODE_INVALID_PARAMETER_VALUE;
    return std::nullopt;
  }
  return parsed->shape;
}

irs::geo::GeoJsonReader& ShapeInput::GeoJson() {
  return _geojson ? *_geojson : _geojson.emplace();
}

}  // namespace duckdb
