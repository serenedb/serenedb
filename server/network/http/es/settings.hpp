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

#include <memory>
#include <string_view>

#include "network/http/es/handlers.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

// Appends the settings of an index, which sdb_es_indices() returns, as the
// answers show them: under "index", or by their full names if flat. `names` is
// a list of names and patterns, empty = all.
void AppendSettings(sdb::utils::JsonBuilder& sb, std::string_view settings,
                    std::string_view names, bool flat);

std::unique_ptr<HttpHandler> MakeSettings(Endpoint endpoint);

}  // namespace sdb::network::http::es
