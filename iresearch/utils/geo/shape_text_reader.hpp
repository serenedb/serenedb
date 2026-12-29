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
#include <vector>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/geojson_reader.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/json/document.hpp"

namespace irs::geo {

struct ShapeTextOptions {
  enum class Format : uint8_t {
    GeoJson,
    Coordinates,
  };

  enum class Part : uint8_t {
    Shape,
    Centroid,
    Point,
  };

  bool operator==(const ShapeTextOptions&) const = default;

  Format format = Format::GeoJson;
  Part part = Part::Shape;
  std::vector<std::string> latitude;
  std::vector<std::string> longitude;
};

class ShapeTextReader {
 public:
  explicit ShapeTextReader(ShapeTextOptions options)
    : _options{std::move(options)} {}

  const ShapeTextOptions& Options() const noexcept { return _options; }

  std::optional<duckdb::string_t> Read(std::string_view text,
                                       duckdb::StringHeap& heap);

 private:
  std::optional<duckdb::string_t> ReadCoordinates(std::string_view text,
                                                  duckdb::StringHeap& heap);

  ShapeTextOptions _options;
  GeoJsonReader _geojson;
  duckdb::JSONTreeParser _parser;
  GlobeShape _shape;
  std::string _error;
};

}  // namespace irs::geo
