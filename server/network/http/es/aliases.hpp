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

#include <iresearch/main/query_result.hpp>
#include <memory>

#include "network/http/es/handlers.hpp"
#include "network/http/result_texts.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

// The rows of sdb_es_aliases, ordered by index.
struct AliasRows {
  explicit AliasRows(duckdb::QueryResult& result);

  // Appends `"aliases":{...}` of the index in the row, and moves the row past
  // that index.
  void Append(size_t& row, sdb::utils::JsonBuilder& sb) const;

  ColumnTexts indices;
  ColumnTexts aliases;
  ColumnTexts writes;
  ColumnTexts filters;
};

std::unique_ptr<HttpHandler> MakeAliases(Endpoint endpoint);

}  // namespace sdb::network::http::es
