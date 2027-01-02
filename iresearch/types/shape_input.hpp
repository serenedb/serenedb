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

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/geo/geojson_reader.hpp"
#include "iresearch/utils/json/document.hpp"

namespace duckdb {

class ShapeLimits {
 public:
  explicit ShapeLimits(const LogicalType& type);

  void TakeAnySrid() noexcept { _srid = 0; }

  std::string FlawOf(const GeometryShape& shape) const;
  std::string FlawOf(uint32_t srid) const;
  std::string Fit(ParsedShape& parsed, StringHeap& heap) const;

 private:
  std::optional<GeometryShape> _shape;
  uint32_t _srid;
  bool _on_globe;
};

class ShapeInput {
 public:
  explicit ShapeInput(const LogicalType& type,
                      BrokenShapes broken = BrokenShapes::REJECT)
    : _limits{type}, _broken{broken} {}

  void TakeAnySrid() noexcept { _limits.TakeAnySrid(); }

  std::optional<string_t> FromText(const string_t& text, StringHeap& heap);
  std::optional<string_t> FromBinary(const string_t& wkb, StringHeap& heap);
  std::optional<string_t> FromGeoJson(const string_t& text, StringHeap& heap);
  std::optional<string_t> FromGeoJson(const JSONNode& value, StringHeap& heap);
  std::optional<string_t> FromPlainGeoJson(std::string_view text,
                                           StringHeap& heap);

  uint32_t GetSrid() const noexcept { return _srid; }
  const std::string& GetError() const noexcept { return _error.message; }
  int GetErrorCode() const noexcept { return _code; }
  bool HasErrorPlace() const noexcept { return static_cast<bool>(_error.at); }
  [[noreturn]] void ThrowError(QueryLocation text = {}) const;

 private:
  std::optional<string_t> Fit(std::optional<ParsedShape> parsed,
                              StringHeap& heap, int code);
  irs::geo::GeoJsonReader& GeoJson();

  ShapeLimits _limits;
  ShapeError _error;
  std::optional<irs::geo::GeoJsonReader> _geojson;
  uint32_t _srid = 0;
  int _code = 0;
  BrokenShapes _broken;
};

}  // namespace duckdb
