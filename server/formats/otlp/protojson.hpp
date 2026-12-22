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

#include <string_view>

#include "server/formats/otlp/model.hpp"
#include "iresearch/utils/json/simdjson_sink.hpp"

namespace sdb::otel {

// `json` is followed by simdjson::SIMDJSON_PADDING readable bytes and is
// parsed in place.
void ParseLogsRequest(std::string_view json, utils::JsonParser& parser,
                      ExportLogsRequest& out);
void ParseTracesRequest(std::string_view json, utils::JsonParser& parser,
                        ExportTracesRequest& out);
void ParseMetricsRequest(std::string_view json, utils::JsonParser& parser,
                         ExportMetricsRequest& out);

}  // namespace sdb::otel
