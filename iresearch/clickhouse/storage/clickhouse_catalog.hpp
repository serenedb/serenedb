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

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/clickhouse/clickhouse_connection.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/clickhouse/storage/clickhouse_schema_entry.hpp>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace duckdb {

class ClickHouseCatalog final : public Catalog {
 public:
  ClickHouseCatalog(AttachedDatabase& db, ClickHouseConnectionParams params);

  const ClickHouseConnectionParams params;

  void Initialize(bool) final {}
  std::string GetCatalogType() final { return "clickhouse"; }
  std::optional<Identifier> GetDefaultSchema() const final {
    return Identifier{params.database};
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
  bool EnforcesUniqueConstraints() const final { return false; }
  bool InMemory() final { return false; }
  std::string GetDBPath() final;
  bool Supports(RemoteCapability capability) const final {
    return capability == RemoteCapability::IS_REMOTE ||
           capability == RemoteCapability::APPLY_DEFAULTS;
  }
  CatalogLookupBehavior CatalogTypeLookupRule(CatalogType type) const final {
    return type == CatalogType::TABLE_ENTRY || type == CatalogType::VIEW_ENTRY
             ? CatalogLookupBehavior::STANDARD
             : CatalogLookupBehavior::NEVER_LOOKUP;
  }

  void ClearCache();
  bool TryGetDescribe(std::string_view key, ClickHouseColumns& columns);
  void StoreDescribe(std::string key, const ClickHouseColumns& columns);

 private:
  void DropSchema(ClientContext& context, DropInfo& info) final;
  ClickHouseSchemaEntry& Schema(std::string_view name);

  absl::Mutex _schemas_mutex;
  case_insensitive_map_t<std::unique_ptr<ClickHouseSchemaEntry>> _schemas
    ABSL_GUARDED_BY(_schemas_mutex);
  std::vector<std::unique_ptr<ClickHouseSchemaEntry>> _retired
    ABSL_GUARDED_BY(_schemas_mutex);
  irs::containers::FlatHashSet<std::string> _found
    ABSL_GUARDED_BY(_schemas_mutex);
  absl::Mutex _describe_mutex;
  irs::containers::NodeHashMap<std::string, ClickHouseColumns> _describe
    ABSL_GUARDED_BY(_describe_mutex);
};

}  // namespace duckdb
