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
#include <vector>
#include <yaclib/coro/task.hpp>

#include "network/http/es/dsl_internal.hpp"
#include "network/http/es/indices.hpp"
#include "network/http/response_writer.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

// scope is for its filters, which don't score.
Aggregation TranslateAggregation(std::string_view name, JsonValue value,
                                 const Scope& scope);

// Refuses a field whose types in the indices don't go together. True = the
// error is written.
bool RefusesAggregation(const std::vector<SearchTarget>& targets,
                        const Aggregation& agg, HttpResponseWriter& writer);

// Appends `"name":{...}`. False = the error is written.
yaclib::Task<bool> RunAggregation(IndexReader& reader,
                                  const std::vector<SearchTarget>& targets,
                                  size_t position, std::string_view index,
                                  sdb::utils::JsonBuilder& sb,
                                  HttpResponseWriter& writer);

}  // namespace sdb::network::http::es
