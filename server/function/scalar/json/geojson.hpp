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

#include <string>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/geojson_reader.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

bool ReadGeoJSON(irs::geo::GeoJsonReader& reader, const JSONNode& value,
                 Vector& target, string_t& result, std::string& error);
bool ReadFirstGeoJSON(irs::geo::GeoJsonReader& reader, std::string_view text,
                      Vector& target, string_t& result);
bool ReadGeoJSON(irs::geo::GeoJsonReader& reader, JSONTreeParser& parser,
                 const string_t& text, Vector& target, string_t& result,
                 std::string& error);

}  // namespace duckdb
