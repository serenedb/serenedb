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

#include "connector/functions/catalog_introspect.h"

#include <absl/strings/str_cat.h>

#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table/listing_function.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/serializer.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/dependency.h"
#include "catalog/entry/foreign_server.h"
#include "catalog/entry/role.h"
#include "pg/connection_context.h"

namespace sdb::connector {
namespace {

struct CatalogSetRow {
  std::string schema;
  std::string_view entry_type;
  std::string name;
  uint64_t entry_oid = 0;
};

constexpr auto kUnsigned = [] -> duckdb::LogicalType {
  return duckdb::LogicalType::UBIGINT;
};

constexpr std::tuple kCatalogSetColumns{
  duckdb::Col{"schema_name", &CatalogSetRow::schema},
  duckdb::Col{"entry_type", &CatalogSetRow::entry_type},
  duckdb::Col{"name", &CatalogSetRow::name},
  // duckdb's own oid for the entry, which the port sets from the serenedb id --
  // so this column and pg_class.oid are the same number.
  duckdb::Col{"entry_oid",
              [](auto& row) { return duckdb::Value::UBIGINT(row.entry_oid); },
              kUnsigned},
  duckdb::Col{"visible", [](auto&) { return true; }},
};

// What is actually in the schema CatalogSets of the current database -- the one
// direct view of the entry port.
duckdb::ListedRows<CatalogSetRow> ListCatalogSets(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput&) {
  std::vector<CatalogSetRow> rows;
  const auto add = [&](std::string schema, duckdb::CatalogEntry& entry) {
    rows.push_back({.schema = std::move(schema),
                    .entry_type = duckdb::CatalogTypeToString(entry.type),
                    .name = entry.name.GetIdentifierName(),
                    .entry_oid = entry.oid});
  };
  const auto add_global = [&](duckdb::CatalogEntry& entry) { add({}, entry); };
  if (auto database = catalog::DefaultSereneDBCatalog(context)) {
    auto& catalog = *database;
    const auto transaction = catalog.GetCatalogTransaction(context);
    std::vector<duckdb::CatalogEntry*> members;
    for (auto& schema_entry : catalog.GetSchemas(context)) {
      auto& schema = schema_entry.get().Cast<catalog::Schema>();
      const auto& schema_name = schema.name.GetIdentifierName();
      // The schema entry itself, which is what owns the sets below. The two
      // static schemas have no definition of their own and are reported by
      // name alone.
      add(schema_name, schema);
      // One type per set, and the entry's own type is reported rather than
      // the set's: tables, views and sequences share a set, as do the two
      // flavours of macro.
      for (const auto type :
           {duckdb::CatalogType::TABLE_ENTRY, duckdb::CatalogType::INDEX_ENTRY,
            duckdb::CatalogType::SEQUENCE_ENTRY,
            duckdb::CatalogType::MACRO_ENTRY, duckdb::CatalogType::TYPE_ENTRY,
            duckdb::CatalogType::TOKENIZER_ENTRY}) {
        schema.Set(type).Scan(transaction, [&](duckdb::CatalogEntry& entry) {
          add(schema_name, entry);
          members.push_back(&entry);
        });
      }
    }
    for (auto* member : members) {
      catalog::ScanSubjects(transaction, *member,
                            [&](duckdb::CatalogEntry& referenced,
                                const duckdb::DependencyDependentFlags&) {
                              rows.push_back({.entry_type = "Dependency",
                                              .name = absl::StrCat(member->oid),
                                              .entry_oid = referenced.oid});
                            });
    }
    // Foreign servers are database children, so their set hangs off the
    // catalog and has no schema name to report.
    catalog.Servers().Scan(transaction, add_global);
  }
  // The two cluster-global sets belong to no database at all, so they are
  // reported whichever one the session is in, with no schema name.
  auto& cluster = catalog::ClusterOf(context);
  const auto transaction = cluster.GetCatalogTransaction(context);
  cluster.Set(duckdb::CatalogType::ROLE_ENTRY).Scan(transaction, add_global);
  cluster.Set(duckdb::CatalogType::DATABASE_ENTRY)
    .Scan(transaction, add_global);
  return rows;
}

constexpr std::tuple kDeferredCatalogColumns{
  // The catalog identity the running transaction's plans stand on.
  duckdb::Col{"catalog_version",
              [](duckdb::ClientContext& context, auto&) {
                return duckdb::Value::UBIGINT(
                  ConnectionContext::Get(context).CatalogEpoch());
              },
              kUnsigned},
};

}  // namespace

void RegisterCatalogIntrospectFunctions(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  auto deferred =
    duckdb::ListingFunction<kDeferredCatalogColumns, duckdb::ListOneRow>(
      "sdb_deferred_catalog");
  deferred.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(deferred));
  auto catalog_sets =
    duckdb::ListingFunction<kCatalogSetColumns, ListCatalogSets>(
      "sdb_catalog_sets");
  catalog_sets.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(catalog_sets));
}

}  // namespace sdb::connector
