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

#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/common/optional_ptr.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/expression.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "catalog/entry/tokenizer.h"
#include "connector/column_id.h"

namespace sdb::connector {

std::vector<ColumnId> KeyColumnIds(const duckdb::CatalogEntry& relation,
                                   std::span<const duckdb::column_t> columns);

bool TermDictIndexable(const duckdb::LogicalType& type);

duckdb::optional_ptr<catalog::TokenizerCatalogEntry> ResolveOpclassTokenizer(
  duckdb::ClientContext& context, duckdb::SchemaCatalogEntry& schema,
  std::string_view name);

// The runtime config of a fresh CREATE INDEX, from the entry duckdb built out
// of the statement plus the binder's output: the bound key expressions and,
// for a view-backed index, the row key type the view planner derived and the
// columns the index uses. A REINDEX after a column changed its type passes the
// config it replaces, whose dictionaries and session settings it keeps.
std::shared_ptr<const catalog::InvertedIndexConfig> BindInvertedIndexConfig(
  duckdb::ClientContext& context, const duckdb::IndexCatalogEntry& entry,
  duckdb::CatalogEntry& relation,
  const std::vector<std::unique_ptr<duckdb::Expression>>& bound_expressions,
  const duckdb::LogicalType& generated_pk_type,
  std::vector<catalog::ColumnRecord> columns = {},
  duckdb::optional_ptr<const catalog::InvertedIndexConfig> replaced = nullptr);

}  // namespace sdb::connector
