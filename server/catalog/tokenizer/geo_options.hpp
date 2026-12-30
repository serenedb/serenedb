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

#include "iresearch/analysis/tokenizers/geo.hpp"
#include "server/catalog/tokenizer/option_help.hpp"

namespace sdb::pg::tokenizer_options {

using namespace std::string_view_literals;

// Geo (shared S2 options)

inline constexpr irs::geo::GeoOptions kGeoDefaults;
inline constexpr OptionInfo kGeoMaxCells{"max_cells", kGeoDefaults.max_cells,
                                         "Maximum number of S2 cells"};
inline constexpr OptionInfo kGeoMinLevel{"min_level", kGeoDefaults.min_level,
                                         "Minimum S2 cell level (0-30)"};
inline constexpr OptionInfo kGeoMaxLevel{
  "max_level", kGeoDefaults.max_level,
  "Maximum S2 cell level (0-30), ~1m precision at level 23"};
inline constexpr OptionInfo kGeoLevelMod{"level_mod",
                                         int32_t{kGeoDefaults.level_mod},
                                         "S2 level modifier (1, 2, or 3)"};
inline constexpr OptionInfo kGeoOptimizeForSpace{
  "optimize_for_space", kGeoDefaults.optimize_for_space,
  "Optimize S2 index for space rather than speed"};

// GeoPoint

inline constexpr OptionInfo kGeoLatitude{
  "latitude", OptionInfo::ListTag{},
  "Path to the latitude field, slash-separated ('lat', 'loc/lat') or a list "
  "of segments (['loc', 'lat']); empty (the default) treats the indexed JSON "
  "value as a [lat, lng] array directly. latitude and longitude must both be "
  "set or both left empty."};
inline constexpr OptionInfo kGeoLongitude{
  "longitude", OptionInfo::ListTag{},
  "Path to the longitude field, slash-separated ('lng', 'loc/lng') or a list "
  "of segments; see latitude for empty-default semantics."};

// GeoJson

void CheckGeoJsonType(std::string_view option, std::string_view value);
void CheckGeoJsonCoding(std::string_view option, std::string_view value);
inline constexpr OptionInfo kGeoJsonType{
  "type", "shape"sv, "GeoJson shape type: shape, centroid, point",
  CheckGeoJsonType};
inline constexpr OptionInfo kGeoJsonCoding{
  "coding", "source"sv,
  "What a found row is checked against: source (the GeoJSON) or wkb (the "
  "shape, stored in the index)",
  CheckGeoJsonCoding};

inline constexpr OptionInfo kGeoS2Options[] = {
  kGeoMaxCells, kGeoMinLevel, kGeoMaxLevel, kGeoLevelMod, kGeoOptimizeForSpace};

inline constexpr OptionInfo kGeoPointOptions[] = {kGeoLatitude, kGeoLongitude};

inline constexpr OptionInfo kGeoJsonOptions[] = {kGeoJsonType, kGeoJsonCoding};

inline constexpr OptionGroup kGeoS2Subgroup{"options", kGeoS2Options, {}};
inline constexpr OptionGroup kGeoPointSubgroups[] = {kGeoS2Subgroup};
inline constexpr OptionGroup kGeoJsonSubgroups[] = {kGeoS2Subgroup};
inline constexpr OptionGroup kGeoPointGroup{
  irs::analysis::GeoPointTokenizer::type_name(),
  kGeoPointOptions,
  kGeoPointSubgroups,
  "encode_geopoint",
  TemplateKind::Tokenizer,
  TemplateInput::Json,
};
inline constexpr OptionGroup kGeoJsonGroup{
  irs::analysis::GeoJsonTokenizer::type_name(),
  kGeoJsonOptions,
  kGeoJsonSubgroups,
  "encode_geojson",
  TemplateKind::Tokenizer,
  TemplateInput::JsonOrShape,
};

}  // namespace sdb::pg::tokenizer_options
