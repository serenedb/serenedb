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

#include "connector/functions/index_paths.h"

#include <absl/strings/str_cat.h>

#include <functional>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/index/json_paths.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <string>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/entry/inverted_index.h"
#include "connector/column_id.h"
#include "search/store.h"
#include "search/store_version.h"

namespace sdb::connector {
namespace {

struct IndexName {
  duckdb::Value database;
  duckdb::Value schema;
  duckdb::Value index;
};

struct IndexPath {
  uint32_t index;
  uint64_t segment;
  duckdb::Value column;
  std::string path;
};

struct IndexPathsState final : duckdb::GlobalTableFunctionState {
  std::vector<IndexName> indexes;
  std::vector<IndexPath> rows;
  size_t offset = 0;
};

std::unique_ptr<duckdb::FunctionData> IndexPathsBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const auto add = [&](std::string_view name, duckdb::LogicalType type) {
    names.emplace_back(name);
    return_types.emplace_back(std::move(type));
  };
  add("database_name", duckdb::LogicalType::VARCHAR);
  add("schema_name", duckdb::LogicalType::VARCHAR);
  add("index_name", duckdb::LogicalType::VARCHAR);
  add("segment", duckdb::LogicalType::BIGINT);
  add("column_name", duckdb::LogicalType::VARCHAR);
  add("path", duckdb::LogicalType::VARCHAR);
  return nullptr;
}

std::string RootName(const catalog::InvertedIndexConfig& config,
                     duckdb::optional_ptr<duckdb::CatalogEntry> relation,
                     irs::field_id root) {
  if (relation && relation->type == duckdb::CatalogType::TABLE_ENTRY) {
    if (const auto* column = FindColumnById(
          relation->Cast<duckdb::TableCatalogEntry>().GetColumns(),
          config.ColumnOf(root))) {
      return std::string{column->Name().GetIdentifierName()};
    }
  }
  if (auto text = config.ExpressionText(root); !text.empty()) {
    return text;
  }
  return absl::StrCat("col", root);
}

void AddPaths(duckdb::ClientContext& context,
              catalog::InvertedIndexEntry& index, IndexPathsState& result) {
  const auto& store = index.Storage() ? index.Storage() : index.SearchStore();
  const auto& config = index.Config();
  if (!store || !config) {
    return;
  }
  const auto state = store->State();
  if (!state) {
    return;
  }
  const auto relation =
    index.GetRelation(index.catalog.GetCatalogTransaction(context));
  const auto position = static_cast<uint32_t>(result.indexes.size());
  bool listed = false;
  for (const auto& segment : state->Segments()) {
    const auto* paths = segment.Base().Field(irs::field_limits::kPaths);
    if (!paths) {
      continue;
    }
    listed = true;
    auto root = irs::field_limits::invalid();
    duckdb::Value column;
    for (auto it = paths->iterator(); it->next();) {
      const auto key = it->value();
      if (const auto key_root = irs::PathKeyRoot(key); key_root != root) {
        root = key_root;
        column = duckdb::Value{RootName(*config, relation, root)};
      }
      result.rows.emplace_back(position, segment.Id(), column,
                               irs::PathText(irs::PathKeyPath(key)));
    }
  }
  if (listed) {
    result.indexes.emplace_back(duckdb::Value{index.catalog.GetName()},
                                duckdb::Value{index.ParentSchemaName()},
                                duckdb::Value{index.name.GetIdentifierName()});
  }
}

std::unique_ptr<duckdb::GlobalTableFunctionState> IndexPathsInit(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto result = std::make_unique<IndexPathsState>();
  const duckdb::CatalogEntryRetriever retriever{
    context, duckdb::Role(context, input.bound_role)};
  const auto holds_indexes = [](duckdb::AttachedDatabase& database) {
    return catalog::IsSereneDB(database.GetCatalog());
  };
  std::vector<std::reference_wrapper<catalog::InvertedIndexEntry>> indexes;
  for (auto& schema :
       duckdb::Catalog::GetAllSchemas(retriever, false, holds_indexes)) {
    duckdb::Catalog::ScanListedEntries(
      retriever, schema.get(), duckdb::CatalogType::INDEX_ENTRY,
      [&](duckdb::CatalogEntry& entry) {
        if (catalog::IsInvertedIndex(entry.Cast<duckdb::IndexCatalogEntry>())) {
          indexes.emplace_back(entry.Cast<catalog::InvertedIndexEntry>());
        }
      });
  }
  for (auto& index : indexes) {
    AddPaths(context, index.get(), *result);
  }
  return result;
}

void IndexPathsExecute(duckdb::ClientContext&,
                       duckdb::TableFunctionInput& input,
                       duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<IndexPathsState>();
  duckdb::idx_t count = 0;
  while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
    const auto& row = state.rows[state.offset++];
    const auto& index = state.indexes[row.index];
    duckdb::idx_t col = 0;
    output.data[col++].SetValue(count, index.database);
    output.data[col++].SetValue(count, index.schema);
    output.data[col++].SetValue(count, index.index);
    output.data[col++].SetValue(
      count, duckdb::Value::BIGINT(duckdb::NumericCast<int64_t>(row.segment)));
    output.data[col++].SetValue(count, row.column);
    output.data[col++].SetValue(count, duckdb::Value{row.path});
    ++count;
  }
  output.SetCardinalityUnsafe(count);
}

}  // namespace

void RegisterIndexPathsFunction(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  loader.AddFunction(duckdb::TableFunction{
    "sdb_index_paths", {}, IndexPathsExecute, IndexPathsBind, IndexPathsInit});
}

}  // namespace sdb::connector
