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

#include <simdjson.h>

#include <expected>
#include <iresearch/common/types/vector.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::connector {

// In degrees.
struct EsPoint {
  double lat = 0;
  double lon = 0;
};

struct EsGeoCell {
  EsPoint low;
  EsPoint high;
};

inline constexpr std::string_view kEsGeoWithinFunction = "sdb_es_geo_within";
inline constexpr std::string_view kEsGeoMetersFunction = "sdb_es_geo_meters";
inline constexpr std::string_view kEsGeoTextFunction = "sdb_es_geo_text";
inline constexpr std::string_view kEsGeoSourceFunction = "sdb_es_geo_source";

// The formats of kEsGeoSourceFunction; any other one is "lat, lon".
inline constexpr std::string_view kEsGeoJson = "geojson";
inline constexpr std::string_view kEsWkt = "wkt";

// Empty if one of them isn't a number.
std::vector<double> ReadEsNumbers(const std::vector<std::string_view>& texts);

std::optional<EsGeoCell> ReadEsGeohash(std::string_view text);

// `text` is the value of a string. Only a document can have a height, which is
// ignored, or a GeoJSON point. The error says what is wrong.
std::expected<EsPoint, std::string> ReadEsPoint(
  simdjson::ondemand::value value, simdjson::ondemand::json_type type,
  std::string_view text, bool in_document);

bool IsEsLatitude(double lat);
bool IsEsLongitude(double lon);

// The point that Elasticsearch keeps of a valid one.
EsPoint RoundEsPoint(EsPoint point);

duckdb::LogicalType EsPointType();
void SetEsPoint(duckdb::Vector& vec, duckdb::idx_t row, EsPoint point);

// The latitude or the longitude of the column, which the index has.
std::string EsLatitudeSql(std::string_view column);
std::string EsLongitudeSql(std::string_view column);

// Holds for the points of a circle, and also for some around it if `exact` is
// set, which then tells them apart.
struct EsCircleSql {
  std::string ranges;
  std::string exact;
};

EsCircleSql EsDistanceSql(std::string_view column, EsPoint center,
                          double meters);

// `low` is the south-western corner; a box crosses the date line if its western
// side is east of the other.
std::string EsBoxSql(std::string_view column, EsPoint low, EsPoint high);

}  // namespace sdb::connector
