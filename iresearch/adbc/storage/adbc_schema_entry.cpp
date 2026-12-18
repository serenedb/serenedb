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

#include "iresearch/adbc/storage/adbc_schema_entry.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/adbc/adbc_scan.hpp"
#include "iresearch/adbc/storage/adbc_catalog.hpp"
#include "iresearch/adbc/storage/adbc_insert.hpp"
#include "iresearch/common/arrow/arrow_appender.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {
namespace {

[[noreturn]] void Unsupported(std::string_view what) {
  throw NotImplementedException("%s is not supported in an ADBC database",
                                std::string{what});
}

}  // namespace

AdbcSchemaEntry::AdbcSchemaEntry(Catalog& catalog, CreateSchemaInfo& info)
  : SchemaCatalogEntry{catalog, info} {}

void AdbcSchemaEntry::ClearCache() {
  absl::MutexLock lock{&_mutex};
  for (auto& [name, table] : _tables) {
    _retired.push_back(std::move(table));
  }
  _tables.clear();
}

void AdbcSchemaEntry::Retire(std::string_view name) {
  absl::MutexLock lock{&_mutex};
  if (auto it = _tables.find(name); it != _tables.end()) {
    _retired.push_back(std::move(it->second));
    _tables.erase(it);
  }
}

AdbcTableEntry& AdbcSchemaEntry::Remember(
  std::string_view name, const std::vector<std::string>& names,
  const std::vector<LogicalType>& types) {
  CreateTableInfo info;
  info.SetSchema(Identifier{this->name.GetIdentifierName()});
  info.SetName(Identifier{std::string{name}});
  for (idx_t i = 0; i < names.size(); ++i) {
    info.columns.AddColumn(ColumnDefinition{Identifier{names[i]}, types[i]});
  }
  absl::MutexLock lock{&_mutex};
  auto& entry = _tables[name];
  if (entry) {
    _retired.push_back(std::move(entry));
  }
  entry = std::make_unique<AdbcTableEntry>(catalog, *this, info);
  return *entry;
}

AdbcTableEntry* AdbcSchemaEntry::Table(ClientContext& context,
                                       std::string_view name) {
  {
    absl::MutexLock lock{&_mutex};
    if (const auto it = _tables.find(name); it != _tables.end()) {
      return it->second.get();
    }
  }
  auto& adbc = catalog.Cast<AdbcCatalog>();
  const auto& schema = this->name.GetIdentifierName();
  if (adbc.TableNames(schema, name).empty()) {
    return nullptr;
  }
  CreateTableInfo info;
  info.SetSchema(Identifier{schema});
  info.SetName(Identifier{std::string{name}});
  adbc.ReadColumns(context, schema, name, info.columns);
  absl::MutexLock lock{&_mutex};
  auto& entry = _tables[name];
  if (!entry) {
    entry = std::make_unique<AdbcTableEntry>(catalog, *this, info);
  }
  return entry.get();
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateTable(
  CatalogTransaction transaction, BoundCreateTableInfo& info) {
  auto& base = info.Base();
  if (base.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
    Unsupported("CREATE OR REPLACE TABLE");
  }
  auto& context = *transaction.context;
  auto& adbc = catalog.Cast<AdbcCatalog>();
  const auto& table = base.GetTableName().GetIdentifierName();
  if (Table(context, table)) {
    if (base.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
      return Table(context, table);
    }
    throw CatalogException("Table with name \"%s\" already exists", table);
  }
  AdbcIngestTarget target{
    .pool = adbc.Pool(),
    .schema = adbc.RemoteSchema(name.GetIdentifierName()),
    .table = table,
  };
  for (const auto& column : base.columns.Logical()) {
    target.names.push_back(column.Name().GetIdentifierName());
    target.types.push_back(column.Type());
  }
  ArrowAppender appender{
    target.types, 0, context.GetClientProperties(),
    ArrowTypeExtensionData::GetExtensionTypes(context, target.types)};
  auto session = adbc.Pool()->Acquire();
  AdbcIngest(context, *session, target, true, appender.Finalize());
  return &Remember(table, target.names, target.types);
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateFunction(
  CatalogTransaction, CreateFunctionInfo&) {
  Unsupported("CREATE FUNCTION");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateIndex(CatalogTransaction,
                                                        CreateIndexInfo&,
                                                        TableCatalogEntry&) {
  Unsupported("CREATE INDEX");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateView(CatalogTransaction,
                                                       CreateViewInfo&) {
  Unsupported("CREATE VIEW");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateSequence(
  CatalogTransaction, CreateSequenceInfo&) {
  Unsupported("CREATE SEQUENCE");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateTableFunction(
  CatalogTransaction, CreateTableFunctionInfo&) {
  Unsupported("CREATE FUNCTION");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateCopyFunction(
  CatalogTransaction, CreateCopyFunctionInfo&) {
  Unsupported("CREATE FUNCTION");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreatePragmaFunction(
  CatalogTransaction, CreatePragmaFunctionInfo&) {
  Unsupported("CREATE FUNCTION");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateCollation(
  CatalogTransaction, CreateCollationInfo&) {
  Unsupported("CREATE COLLATION");
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::CreateType(CatalogTransaction,
                                                       CreateTypeInfo&) {
  Unsupported("CREATE TYPE");
}

void AdbcSchemaEntry::Alter(CatalogTransaction, AlterInfo&) {
  Unsupported("ALTER");
}

void AdbcSchemaEntry::Scan(ClientContext& context, CatalogType type,
                           const std::function<void(CatalogEntry&)>& callback) {
  if (type != CatalogType::TABLE_ENTRY) {
    return;
  }
  auto& adbc = catalog.Cast<AdbcCatalog>();
  for (const auto& table : adbc.TableNames(name.GetIdentifierName())) {
    if (auto* entry = Table(context, table)) {
      callback(*entry);
    }
  }
}

void AdbcSchemaEntry::Scan(CatalogType,
                           const std::function<void(CatalogEntry&)>&) {
  throw NotImplementedException("Scan without context not supported");
}

void AdbcSchemaEntry::DropEntry(ClientContext&, DropInfo& info) {
  if (info.type != CatalogType::TABLE_ENTRY) {
    Unsupported("DROP of anything but a table");
  }
  auto& adbc = catalog.Cast<AdbcCatalog>();
  const auto& table = info.GetQualifiedName().Name().GetIdentifierName();
  {
    auto session = adbc.Pool()->Acquire();
    AdbcQuery query{*session};
    query.SetSql(absl::StrCat(
      "DROP TABLE ", adbc.RemoteName(name.GetIdentifierName(), table)));
    query.Execute(nullptr);
  }
  Retire(table);
}

optional_ptr<CatalogEntry> AdbcSchemaEntry::LookupEntry(
  CatalogTransaction transaction, const EntryLookupInfo& lookup_info) {
  if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  return Table(*transaction.context, lookup_info.GetEntryName());
}

}  // namespace duckdb
