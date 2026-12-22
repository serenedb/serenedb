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

#include "server/catalog/entry.hpp"
#include "server/catalog/entry/index.hpp"
#include "server/catalog/entry/schema.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/session/client_context.hpp"
#include "server/planner/expression/expression.hpp"
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "server/catalog/entry/inverted_index.hpp"
#include "server/catalog/entry/tokenizer.hpp"
#include "server/catalog/column_id.hpp"

namespace sdb::connector {

std::vector<ColumnId> KeyColumnIds(const duckdb::CatalogEntry& relation,
                                   std::span<const duckdb::column_t> columns);

bool TermDictIndexable(const duckdb::LogicalType& type);

duckdb::optional_ptr<catalog::TokenizerCatalogEntry> ResolveOpclassTokenizer(
  duckdb::ClientContext& context, duckdb::SchemaCatalogEntry& schema,
  std::string_view name);

// The runtime config of a fresh CREATE INDEX, from the entry duckdb built out
// of the statement plus the binder's output: the bound key expressions and,
// for a view-backed index, the row key type the view planner derived.
std::shared_ptr<const catalog::InvertedIndexConfig> BindInvertedIndexConfig(
  duckdb::ClientContext& context, const duckdb::IndexCatalogEntry& entry,
  duckdb::CatalogEntry& relation,
  const std::vector<std::unique_ptr<duckdb::Expression>>& bound_expressions,
  const duckdb::LogicalType& generated_pk_type);

}  // namespace sdb::connector
