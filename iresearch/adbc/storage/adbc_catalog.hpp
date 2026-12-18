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

#include <absl/synchronization/mutex.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/adbc/adbc_driver.hpp"
#include "iresearch/adbc/storage/adbc_schema_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

// A database another system serves through an ADBC driver. A database
// without schemas, such as SQLite's, shows its tables in the schema main.
class AdbcCatalog final : public Catalog {
 public:
  AdbcCatalog(AttachedDatabase& db, AdbcSource source, std::string path,
              std::string delimiter, size_t pool_size);

  void Initialize(bool) final {}
  std::string GetCatalogType() final { return "adbc"; }
  std::optional<Identifier> GetDefaultSchema() const final {
    return Identifier{_default_schema};
  }

  optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction,
                                          CreateSchemaInfo& info) final;
  void ScanSchemas(ClientContext& context,
                   std::function<void(SchemaCatalogEntry&)> callback) final;
  optional_ptr<SchemaCatalogEntry> LookupSchema(
    CatalogTransaction transaction, const EntryLookupInfo& schema_lookup,
    OnEntryNotFound if_not_found) final;

  PhysicalOperator& PlanCreateTableAs(ClientContext& context,
                                      PhysicalPlanGenerator& planner,
                                      LogicalCreateTable& op,
                                      PhysicalOperator& plan) final;
  PhysicalOperator& PlanInsert(ClientContext& context,
                               PhysicalPlanGenerator& planner,
                               LogicalInsert& op,
                               optional_ptr<PhysicalOperator> plan) final;
  PhysicalOperator& PlanDelete(ClientContext& context,
                               PhysicalPlanGenerator& planner,
                               LogicalDelete& op, PhysicalOperator& plan) final;
  PhysicalOperator& PlanUpdate(ClientContext& context,
                               PhysicalPlanGenerator& planner,
                               LogicalUpdate& op, PhysicalOperator& plan) final;
  PhysicalOperator& PlanMergeInto(ClientContext& context,
                                  PhysicalPlanGenerator& planner,
                                  LogicalMergeInto& op,
                                  PhysicalOperator& plan) final;
  std::unique_ptr<LogicalOperator> BindCreateIndex(
    Binder& binder, CreateStatement& stmt, TableCatalogEntry& table,
    std::unique_ptr<LogicalOperator> plan) final;

  DatabaseSize GetDatabaseSize(ClientContext& context) final;
  bool InMemory() final { return false; }
  std::string GetDBPath() final { return _path; }
  bool Supports(RemoteCapability capability) const final {
    return capability == RemoteCapability::IS_REMOTE;
  }
  CatalogLookupBehavior CatalogTypeLookupRule(CatalogType type) const final {
    return type == CatalogType::TABLE_ENTRY
             ? CatalogLookupBehavior::STANDARD
             : CatalogLookupBehavior::NEVER_LOOKUP;
  }

  void ClearCache();

  const std::shared_ptr<AdbcPool>& Pool() const noexcept { return _pool; }
  const std::string& Delimiter() const noexcept { return _delimiter; }
  // The schema's name in the other database, empty when it has no schemas.
  std::string RemoteSchema(std::string_view schema) const;
  // schema.table, or table alone, quoted for the other database.
  std::string RemoteName(std::string_view schema, std::string_view table) const;
  // The tables of a schema; with a table, that one alone when it exists.
  std::vector<std::string> TableNames(std::string_view schema,
                                      std::string_view table = {});
  // The columns of a table as the other database declares them; a driver
  // that cannot tell describes the rows of the table instead.
  void ReadColumns(ClientContext& context, std::string_view schema,
                   std::string_view table, ColumnList& columns);

 private:
  void DropSchema(ClientContext& context, DropInfo& info) final;
  AdbcSchemaEntry& Schema(std::string_view name);
  std::vector<std::string> SchemaNames();

  const std::shared_ptr<AdbcPool> _pool;
  const std::string _path;
  const std::string _delimiter;
  std::optional<std::string> _remote_catalog;
  std::string _default_schema;
  bool _no_schemas = false;
  absl::Mutex _mutex;
  bool _listed ABSL_GUARDED_BY(_mutex) = false;
  std::vector<std::string> _names ABSL_GUARDED_BY(_mutex);
  irs::containers::NodeHashMap<std::string, std::unique_ptr<AdbcSchemaEntry>>
    _schemas ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
