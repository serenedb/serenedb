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

#include <iresearch/common/error_data.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "catalog/lookup.hpp"
#include "connector/functions/es_alias.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/indices.hpp"
#include "network/http/handler.hpp"
#include "network/http/response_writer.hpp"
#include "network/http/result_texts.hpp"

namespace sdb::network::http::es {

// What a request, or an item of _msearch, reads and by which body.
struct IndicesRead {
  std::string_view index;
  std::string_view body;
  connector::EsIndicesOptions options;
};

// Parses a request, which fills the target's spec, and again with the rows of
// the statements the first pass asked for.
template<typename Parse>
yaclib::Task<bool> Translate(IndexReader& reader, SearchTarget& target,
                             http::HttpResponseWriter& writer, Parse parse) {
  auto& spec = target.spec;
  spec.index = target.index;
  spec.clock = &reader.Clock();
  spec.filters = target.filters;
  const auto initial = spec;
  while (parse(target) && ApplyFilters(target, writer)) {
    if (spec.lookups.wanted.empty()) {
      if (spec.nearest) {
        SearchNearest(target);
      }
      co_return true;
    }
    auto lookups = std::move(spec.lookups);
    for (const auto& sql : lookups.wanted) {
      auto result = co_await reader.Run(sql, target.index);
      if (!result) {
        co_return false;
      }
      std::vector<ColumnTexts> columns;
      for (size_t i = 0; i < result->ColumnCount(); ++i) {
        columns.emplace_back(*result, i, CellText::kSqlText);
      }
      auto& rows = lookups.found[sql];
      for (size_t row = 0; row < columns.front().size(); ++row) {
        rows.emplace_back(columns |
                          std::views::transform([&](const auto& column) {
                            return std::string{column[row]};
                          }) |
                          std::ranges::to<std::vector>());
      }
    }
    lookups.wanted.clear();
    spec = initial;
    spec.lookups = std::move(lookups);
  }
  co_return false;
}

// Translates the body for each index the request names, by that index's types.
// False = the error is written.
template<typename Parse>
yaclib::Task<bool> FetchTargets(RequestContext& ctx, const IndicesRead& read,
                                IndexReader& reader,
                                std::vector<SearchTarget>& targets,
                                http::HttpResponseWriter& writer, Parse parse) {
  try {
    auto& context = *ctx.Connection().context;
    context.RunFunctionInTransaction([&] {
      for (auto& [table, filters] : connector::ResolveEsIndices(
             catalog::SessionLookup(context), read.index, read.options)) {
        targets.push_back({
          .index = table.object->header.name,
          .fields = FieldTypesOf(table),
          .filters = std::move(filters),
        });
      }
    });
  } catch (const std::exception& ex) {
    WriteSqlError(writer, duckdb::ErrorData{ex});
    co_return false;
  }
  for (auto& target : targets) {
    if (!co_await Translate(reader, target, writer, parse)) {
      co_return false;
    }
  }
  co_return true;
}

}  // namespace sdb::network::http::es
