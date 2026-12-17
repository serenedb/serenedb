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
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/driver_loader.hpp>
#include <iresearch/utils/serializer.hpp>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>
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

// The output vectors are freshly initialized flat vectors, so write them
// directly instead of building a duckdb::Value per cell.
void SetUnsigned(duckdb::Vector& vec, duckdb::idx_t i, uint64_t v) {
  duckdb::FlatVector::GetDataMutable<uint64_t>(vec)[i] = v;
}

void SetString(duckdb::Vector& vec, duckdb::idx_t i, std::string_view v) {
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[i] =
    duckdb::StringVector::AddString(vec, v);
}

struct CatalogSetRow {
  std::string schema;
  std::string_view entry_type;
  std::string name;
  uint64_t entry_oid = 0;
  bool visible = false;
};

struct CatalogSetsState final : duckdb::GlobalTableFunctionState {
  std::vector<CatalogSetRow> rows;
  size_t offset = 0;
  bool loaded = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
    return std::make_unique<CatalogSetsState>();
  }
};

std::unique_ptr<duckdb::FunctionData> CatalogSetsBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  names.emplace_back("schema_name");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  names.emplace_back("entry_type");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  names.emplace_back("name");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  // duckdb's own oid for the entry, which the port sets from the serenedb id --
  // so this column and pg_class.oid are the same number.
  names.emplace_back("entry_oid");
  return_types.emplace_back(duckdb::LogicalType::UBIGINT);
  names.emplace_back("visible");
  return_types.emplace_back(duckdb::LogicalType::BOOLEAN);
  return std::make_unique<duckdb::TableFunctionData>();
}

// What is actually in the schema CatalogSets of the current database -- the one
// direct view of the entry port. `visible` says whether the version chain
// answers this transaction, so an entry another session has not committed shows
// up as present and invisible.
void CatalogSetsExecute(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input,
                        duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<CatalogSetsState>();
  if (!state.loaded) {
    state.loaded = true;
    if (auto database = catalog::DefaultSereneDBCatalog(context)) {
      auto& catalog = *database;
      const auto transaction = catalog.GetCatalogTransaction(context);
      std::vector<duckdb::CatalogEntry*> members;
      for (auto& schema_entry : catalog.GetSchemas(context)) {
        auto& schema = schema_entry.get().Cast<catalog::Schema>();
        // The schema entry itself, which is what owns the sets below. The two
        // static schemas have no definition of their own and are reported by
        // name alone.
        state.rows.push_back(
          {.schema = schema.name.GetIdentifierName(),
           .entry_type = duckdb::CatalogTypeToString(schema.type),
           .name = schema.name.GetIdentifierName(),
           .entry_oid = schema.oid,
           .visible = true});
        // One type per set, and the entry's own type is reported rather than
        // the set's: tables, views and sequences share a set, as do the two
        // flavours of macro.
        for (const auto type :
             {duckdb::CatalogType::TABLE_ENTRY,
              duckdb::CatalogType::INDEX_ENTRY,
              duckdb::CatalogType::SEQUENCE_ENTRY,
              duckdb::CatalogType::MACRO_ENTRY, duckdb::CatalogType::TYPE_ENTRY,
              duckdb::CatalogType::TOKENIZER_ENTRY}) {
          schema.Set(type).Scan(transaction, [&](duckdb::CatalogEntry& entry) {
            state.rows.push_back(
              {.schema = schema.name.GetIdentifierName(),
               .entry_type = duckdb::CatalogTypeToString(entry.type),
               .name = entry.name.GetIdentifierName(),
               .entry_oid = entry.oid,
               .visible = true});
            members.push_back(&entry);
          });
        }
      }
      for (auto* member : members) {
        catalog::ScanSubjects(
          transaction, *member,
          [&](duckdb::CatalogEntry& referenced,
              const duckdb::DependencyDependentFlags&) {
            state.rows.push_back({.schema = {},
                                  .entry_type = "Dependency",
                                  .name = absl::StrCat(member->oid),
                                  .entry_oid = referenced.oid,
                                  .visible = true});
          });
      }
      // Foreign servers are database children, so their set hangs off the
      // catalog and has no schema name to report.
      catalog.Servers().Scan(transaction, [&](duckdb::CatalogEntry& entry) {
        state.rows.push_back(
          {.schema = {},
           .entry_type = duckdb::CatalogTypeToString(entry.type),
           .name = entry.name.GetIdentifierName(),
           .entry_oid = entry.oid,
           .visible = true});
      });
    }
    // The two cluster-global sets belong to no database at all, so they are
    // reported whichever one the session is in, with no schema name.
    auto& cluster = catalog::ClusterOf(context);
    {
      const auto transaction = cluster.GetCatalogTransaction(context);
      const auto row = [&](duckdb::CatalogEntry& entry) {
        state.rows.push_back(
          {.schema = {},
           .entry_type = duckdb::CatalogTypeToString(entry.type),
           .name = entry.name.GetIdentifierName(),
           .entry_oid = entry.oid,
           .visible = true});
      };
      cluster.Set(duckdb::CatalogType::ROLE_ENTRY).Scan(transaction, row);
      cluster.Set(duckdb::CatalogType::DATABASE_ENTRY).Scan(transaction, row);
    }
  }
  const auto n =
    std::min<size_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
  for (size_t i = 0; i < n; ++i) {
    const auto& row = state.rows[state.offset + i];
    SetString(output.data[0], i, row.schema);
    SetString(output.data[1], i, row.entry_type);
    SetString(output.data[2], i, row.name);
    SetUnsigned(output.data[3], i, row.entry_oid);
    duckdb::FlatVector::GetDataMutable<bool>(output.data[4])[i] = row.visible;
  }
  state.offset += n;
  output.SetChildCardinality(n);
}

std::unique_ptr<duckdb::FunctionData> DeferredCatalogBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  names.emplace_back("catalog_version");
  return_types.emplace_back(duckdb::LogicalType::UBIGINT);
  return std::make_unique<duckdb::TableFunctionData>();
}

struct OneRowState final : duckdb::GlobalTableFunctionState {
  bool emitted = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
    return std::make_unique<OneRowState>();
  }
};

// The catalog identity the running transaction's plans stand on.
void DeferredCatalogExecute(duckdb::ClientContext& context,
                            duckdb::TableFunctionInput& data,
                            duckdb::DataChunk& output) {
  auto& state = data.global_state->Cast<OneRowState>();
  if (std::exchange(state.emitted, true)) {
    output.SetCardinalityUnsafe(0);
    return;
  }
  duckdb::FlatVector::Writer<uint64_t>(output.data[0], 1)
    .WriteValue(ConnectionContext::Get(context).CatalogEpoch());
  output.SetCardinalityUnsafe(1);
}

std::unique_ptr<duckdb::FunctionData> LoadedDriversBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  names.emplace_back("driver_name");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  names.emplace_back("path");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  names.emplace_back("version");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  names.emplace_back("initialized");
  return_types.emplace_back(duckdb::LogicalType::BOOLEAN);
  return std::make_unique<duckdb::TableFunctionData>();
}

struct LoadedDriversState final : duckdb::GlobalTableFunctionState {
  std::vector<irs::DriverStatus> rows = irs::LoadedDrivers();
  size_t offset = 0;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
    return std::make_unique<LoadedDriversState>();
  }
};

void LoadedDriversExecute(duckdb::ClientContext&,
                          duckdb::TableFunctionInput& input,
                          duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<LoadedDriversState>();
  const auto n =
    std::min<size_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
  for (size_t i = 0; i < n; ++i) {
    const auto& row = state.rows[state.offset + i];
    SetString(output.data[0], i, row.name);
    SetString(output.data[1], i, row.path);
    SetString(output.data[2], i, row.version);
    duckdb::FlatVector::GetDataMutable<bool>(output.data[3])[i] =
      row.initialized;
  }
  state.offset += n;
  output.SetChildCardinality(n);
}

}  // namespace

void RegisterCatalogIntrospectFunctions(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  duckdb::TableFunction deferred{"sdb_deferred_catalog",
                                 {},
                                 DeferredCatalogExecute,
                                 DeferredCatalogBind,
                                 OneRowState::Init};
  deferred.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(deferred);
  duckdb::TableFunction catalog_sets{"sdb_catalog_sets",
                                     {},
                                     CatalogSetsExecute,
                                     CatalogSetsBind,
                                     CatalogSetsState::Init};
  catalog_sets.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(catalog_sets);
  duckdb::TableFunction loaded_drivers{"sdb_loaded_drivers",
                                       {},
                                       LoadedDriversExecute,
                                       LoadedDriversBind,
                                       LoadedDriversState::Init};
  loaded_drivers.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(loaded_drivers);
}

}  // namespace sdb::connector
