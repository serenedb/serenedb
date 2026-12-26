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

#include "connector/functions/es_mapping.hpp"

namespace sdb::connector {

EsIndexSettings ReadEsSettings(simdjson::ondemand::value settings);

// Applies the body of PUT _settings to the tags of an index. preserve = keep
// the settings that the index has.
void UpdateEsSettings(std::string_view index, std::string_view body,
                      bool preserve, catalog::Tags& tags);

// {"number_of_shards":"1",...}, without "index.".
std::string EsSettingsJson(std::string_view index, const catalog::Tags& tags);

}  // namespace sdb::connector
