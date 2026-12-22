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

#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/storage/database_size.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {

ClickHouseCatalog::ClickHouseCatalog(AttachedDatabase& db,
                                     ClickHouseConnectionParams params)
  : Catalog{db}, params{std::move(params)} {}

ClickHouseSchemaEntry& ClickHouseCatalog::Schema(std::string_view name) {
  absl::MutexLock lock{&_schemas_mutex};
  auto& entry = _schemas[std::string{name}];
  if (!entry) {
    CreateSchemaInfo info;
    info.SetSchema(Identifier{std::string{name}});
    entry = std::make_unique<ClickHouseSchemaEntry>(*this, info);
  }
  return *entry;
}

optional_ptr<CatalogEntry> ClickHouseCatalog::CreateSchema(
  CatalogTransaction transaction, CreateSchemaInfo& info) {
  if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
    throw NotImplementedException(
      "CREATE OR REPLACE SCHEMA is not supported for ClickHouse; DROP it "
      "explicitly");
  }
  const auto& name = info.GetQualifiedName().Schema().GetIdentifierName();
  const auto sql = absl::StrCat(
    "CREATE DATABASE ",
    info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS "
                                                             : "",
    ClickHouseQuoteIdentifier(name));
  ClickHouseExecute(transaction.context, params,
                    {.op = "creating database", .sql = sql});
  return &Schema(name);
}

void ClickHouseCatalog::DropSchema(ClientContext& context, DropInfo& info) {
  const auto& name = info.GetQualifiedName().Name().GetIdentifierName();
  const auto sql =
    absl::StrCat("DROP DATABASE IF EXISTS ", ClickHouseQuoteIdentifier(name));
  ClickHouseExecute(&context, params, {.op = "dropping database", .sql = sql});
  absl::MutexLock lock{&_schemas_mutex};
  _found.erase(name);
  if (auto it = _schemas.find(name); it != _schemas.end()) {
    _retired.push_back(std::move(it->second));
    _schemas.erase(it);
  }
}

void ClickHouseCatalog::ClearCache() {
  {
    absl::MutexLock lock{&_describe_mutex};
    _describe.clear();
  }
  absl::MutexLock lock{&_schemas_mutex};
  _found.clear();
  for (auto& [name, schema] : _schemas) {
    schema->ClearCache();
  }
}

bool ClickHouseCatalog::TryGetDescribe(std::string_view key,
                                       ClickHouseColumns& columns) {
  absl::MutexLock lock{&_describe_mutex};
  const auto it = _describe.find(key);
  if (it == _describe.end()) {
    return false;
  }
  columns = it->second;
  return true;
}

void ClickHouseCatalog::StoreDescribe(std::string key,
                                      const ClickHouseColumns& columns) {
  absl::MutexLock lock{&_describe_mutex};
  _describe.try_emplace(std::move(key), columns);
}

std::unique_ptr<LogicalOperator> ClickHouseCatalog::BindCreateIndex(
  Binder&, CreateStatement&, TableCatalogEntry&,
  std::unique_ptr<LogicalOperator>) {
  throw NotImplementedException(
    "ClickHouse databases are read-only: CREATE INDEX not supported");
}

void ClickHouseCatalog::ScanSchemas(
  ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback) {
  std::vector<std::string> names;
  ReadClickHouse(context, params, "listing databases",
                 "SELECT name FROM system.databases", [&](DataChunk& chunk) {
                   const auto* values =
                     FlatVector::GetData<string_t>(chunk.data[0]);
                   irs::containers::ReserveMore(names, chunk.size());
                   for (idx_t row = 0; row < chunk.size(); ++row) {
                     names.emplace_back(values[row].AsView());
                   }
                 });
  for (const auto& name : names) {
    callback(Schema(name));
  }
}

optional_ptr<SchemaCatalogEntry> ClickHouseCatalog::LookupSchema(
  CatalogTransaction transaction, const EntryLookupInfo& schema_lookup,
  OnEntryNotFound if_not_found) {
  const auto& name = schema_lookup.GetEntryName();
  const bool nested = schema_lookup.IsNestedSchema();
  bool found = false;
  if (!nested) {
    absl::MutexLock lock{&_schemas_mutex};
    found = _found.contains(name);
  }
  if (!found && !nested) {
    ReadClickHouse(
      *transaction.context, params, "probing database",
      absl::StrCat("SELECT name FROM system.databases WHERE name = ",
                   ClickHouseStringLiteral(name)),
      [&](DataChunk& chunk) { found |= chunk.size() != 0; });
  }
  if (found) {
    {
      absl::MutexLock lock{&_schemas_mutex};
      _found.insert(name);
    }
    return &Schema(name);
  }
  if (if_not_found == OnEntryNotFound::RETURN_NULL) {
    return nullptr;
  }
  throw BinderException("Schema with name \"%s\" not found", name);
}

DatabaseSize ClickHouseCatalog::GetDatabaseSize(ClientContext& context) {
  DatabaseSize size;
  ReadClickHouse(
    context, params, "reading database size",
    absl::StrCat("SELECT sum(bytes_on_disk) FROM system.parts WHERE "
                 "database = ",
                 ClickHouseStringLiteral(params.database), " AND active"),
    [&](DataChunk& chunk) {
      if (chunk.size() != 0) {
        size.bytes = FlatVector::GetData<uint64_t>(chunk.data[0])[0];
      }
    });
  return size;
}

std::string ClickHouseCatalog::GetDBPath() {
  return absl::StrCat(params.host, ":", params.Port(), "/", params.database);
}

}  // namespace duckdb
