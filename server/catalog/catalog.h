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

#include <absl/functional/function_ref.h>

#include <atomic>
#include <iresearch/common/file_system.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/database_directory.h"
#include "catalog/entry/foreign_server.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "catalog/entry/subscription.h"
#include "catalog/snapshot.h"
#include "utils/lockfile.h"

namespace duckdb {

class PhysicalPlanGenerator;
class PhysicalOperator;
class LogicalInsert;
class LogicalCreateTable;
class LogicalMergeInto;

}  // namespace duckdb
namespace sdb::catalog {

struct ForeignLog {
  std::string dir;
  std::string snapshot;
  duckdb::idx_t database = 0;
  FileLock lock;
};

class SereneDBCatalog final : public BaseCatalog {
 public:
  static constexpr const char* kStorageType = "serenedb";

  SereneDBCatalog(duckdb::AttachedDatabase& db,
                  std::shared_ptr<DatabaseDirectory> directory, bool durable)
    : BaseCatalog{db, true},
      _directory{std::move(directory)},
      _durable{durable} {}

  SereneDBCatalog(duckdb::AttachedDatabase& db,
                  std::shared_ptr<DatabaseDirectory> directory,
                  ForeignLog foreign)
    : BaseCatalog{db, true},
      _directory{std::move(directory)},
      _durable{false},
      _foreign{std::make_unique<ForeignLog>(std::move(foreign))} {}

  const std::shared_ptr<DatabaseDirectory>& Directory() const noexcept {
    return _directory;
  }
  std::string StoragePath(duckdb::CatalogTransaction transaction,
                          const duckdb::CatalogEntry& entry,
                          duckdb::idx_t tablespace);
  void Place(duckdb::CatalogTransaction transaction, duckdb::CreateInfo& info,
             duckdb::optional_ptr<const duckdb::CatalogEntry> indexed);
  duckdb::optional_ptr<duckdb::CatalogEntry> PlacementTablespace(
    duckdb::ClientContext& context, const duckdb::CreateInfo& info,
    duckdb::optional_ptr<const duckdb::CatalogEntry> indexed) final;
  CatalogSnapshots& Snapshots() noexcept { return _snapshots; }
  EntrySet& Servers() noexcept { return _servers; }
  EntrySet& Subscriptions() noexcept { return _subscriptions; }
  void ScanEntries(duckdb::CatalogTransaction transaction,
                   absl::FunctionRef<void(duckdb::CatalogEntry&)> callback);

  void RequireSubscription(duckdb::ClientContext& context,
                           const duckdb::RoleAccess& role,
                           const duckdb::CreateSubscriptionInfo& info) final;
  void RequireSubscription(
    duckdb::ClientContext& context, const duckdb::RoleAccess& role,
    duckdb::CatalogEntry& subscription,
    duckdb::optional_ptr<const duckdb::AlterSubscriptionInfo> alter) final;
  duckdb::optional_ptr<duckdb::CatalogEntry> CreateSubscription(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateSubscriptionInfo& info) final;
  void DropSubscription(duckdb::CatalogTransaction transaction,
                        duckdb::DropInfo& info) final;
  void Vacuum(duckdb::ClientContext& context,
              const duckdb::VacuumOptions& options,
              duckdb::optional_ptr<duckdb::CatalogEntry> target) final;
  void Reindex(duckdb::ClientContext& context,
               const duckdb::QualifiedName& index) final;
  void ExecuteJob(duckdb::ClientContext& context,
                  duckdb::CatalogEntry& job) final;

  EntrySet* FindSet(duckdb::CatalogType type) final;

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateForeignServer(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateForeignServerInfo& info) final;
  void DropForeignServer(duckdb::CatalogTransaction transaction,
                         duckdb::DropInfo& info) final;

  void ReplayCreate(duckdb::ClientContext& context,
                    std::unique_ptr<duckdb::CreateInfo> info) final;
  void ReplayDrop(duckdb::ClientContext& context,
                  duckdb::CatalogEntry& entry) final;
  void DropSchemaEntry(duckdb::CatalogTransaction transaction,
                       const duckdb::SchemaCatalogEntry& schema) final;

  std::string GetCatalogType() final { return kStorageType; }
  duckdb::DatabaseSize GetDatabaseSize(duckdb::ClientContext& context) final;

  duckdb::SqlCompatibility Compatibility() const final {
    return duckdb::SqlCompatibility::POSTGRES;
  }

  bool SupportsMultipleDMLCTEs() const final { return true; }
  bool LogsSequences() const final { return _durable; }
  void LogSequenceValue(const duckdb::SequenceValue& value) final;
  bool IsDropped() const { return _detached.load(std::memory_order_acquire); }
  bool Durable() const final { return _durable; }
  bool InMemory() final { return !_durable && !_foreign; }
  std::string GetDBPath() final;

  void Initialize(bool load_builtin) final;
  void FinalizeLoad(duckdb::optional_ptr<duckdb::ClientContext> context) final;

  void OnDetach(duckdb::ClientContext& context) final;

  void Alter(duckdb::CatalogTransaction transaction,
             duckdb::AlterInfo& info) final;

  std::optional<duckdb::Identifier> GetDefaultSchema() const final {
    return duckdb::Identifier{GetAttached().IsTemporary()
                                ? irs::StaticStrings::kPgTempSchema
                                : irs::StaticStrings::kPublic};
  }

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateSchema(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateSchemaInfo& info) final;

  std::unique_ptr<duckdb::CatalogEntry> MakeTable(
    duckdb::CatalogTransaction transaction, Schema& schema,
    duckdb::BoundCreateTableInfo& info) final;

  std::unique_ptr<duckdb::CatalogEntry> MakeIndex(
    duckdb::CatalogTransaction transaction, Schema& schema,
    duckdb::CreateIndexInfo& info, duckdb::CatalogEntry& relation) final;

  bool SupportsInsertOnConflict() const final { return true; }

  duckdb::ConflictReplace GetConflictReplace(
    duckdb::ClientContext& context, duckdb::TableCatalogEntry& table,
    const irs::containers::NodeHashSet<duckdb::column_t>& key,
    const std::vector<duckdb::PhysicalIndex>& columns) final;

  duckdb::PhysicalOperator& PlanInsert(
    duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
    duckdb::LogicalInsert& op,
    duckdb::optional_ptr<duckdb::PhysicalOperator> plan) final;

  duckdb::PhysicalOperator& PlanDelete(duckdb::ClientContext& context,
                                       duckdb::PhysicalPlanGenerator& planner,
                                       duckdb::LogicalDelete& op,
                                       duckdb::PhysicalOperator& plan) final;

  duckdb::PhysicalOperator& PlanCreateTableAs(
    duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
    duckdb::LogicalCreateTable& op, duckdb::PhysicalOperator& plan) final;

  duckdb::PhysicalOperator& PlanUpdate(duckdb::ClientContext& context,
                                       duckdb::PhysicalPlanGenerator& planner,
                                       duckdb::LogicalUpdate& op,
                                       duckdb::PhysicalOperator& plan) final;

  duckdb::PhysicalOperator& PlanMergeInto(
    duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
    duckdb::LogicalMergeInto& op, duckdb::PhysicalOperator& plan) final;

  std::unique_ptr<duckdb::LogicalOperator> BindCreateIndex(
    duckdb::Binder& binder, duckdb::CreateStatement& stmt,
    duckdb::TableCatalogEntry& table,
    std::unique_ptr<duckdb::LogicalOperator> plan) final;

  std::unique_ptr<duckdb::LogicalOperator> BindCreateViewIndex(
    duckdb::Binder& binder, duckdb::CreateStatement& stmt,
    duckdb::ViewCatalogEntry& view,
    std::unique_ptr<duckdb::LogicalOperator> plan) final;

  void BindIndexDefinition(duckdb::Binder& binder,
                           duckdb::CreateStatement& stmt,
                           duckdb::CatalogEntry& target);

  void RefuseUnsupportedAlter(duckdb::ClientContext& context,
                              duckdb::AlterInfo& info);

  std::unique_ptr<duckdb::LogicalOperator> BindAlterAddIndex(
    duckdb::Binder& binder, duckdb::TableCatalogEntry& table_entry,
    std::unique_ptr<duckdb::LogicalOperator> plan,
    std::unique_ptr<duckdb::CreateIndexInfo> create_info,
    std::unique_ptr<duckdb::AlterTableInfo> alter_info) final;
  std::unique_ptr<duckdb::LogicalOperator> BindAlterConstraint(
    duckdb::Binder& binder, duckdb::TableCatalogEntry& table,
    std::unique_ptr<duckdb::AlterTableInfo> info) final;
  duckdb::PhysicalOperator& PlanAlter(duckdb::ClientContext& context,
                                      duckdb::PhysicalPlanGenerator& planner,
                                      duckdb::LogicalAlter& op,
                                      duckdb::PhysicalOperator& plan) final;

  duckdb::ErrorData SupportsCreateTable(
    duckdb::BoundCreateTableInfo& info) final;
  void VerifyColumnCompression(duckdb::ClientContext& context,
                               const duckdb::CreateTableInfo& info,
                               const duckdb::ColumnDefinition& column,
                               const duckdb::LogicalType& type) const final;

  void ScanOwned(
    duckdb::CatalogTransaction transaction,
    const std::function<void(duckdb::CatalogEntry&)>& callback) final;

 private:
  void AlterSubscription(duckdb::CatalogTransaction transaction,
                         duckdb::AlterInfo& info);
  void AlterForeignServer(duckdb::CatalogTransaction transaction,
                          duckdb::AlterInfo& info);
  void ReassignOwned(duckdb::CatalogTransaction transaction,
                     const duckdb::AlterOwnedInfo& info);
  void DropOwned(duckdb::CatalogTransaction transaction,
                 const duckdb::AlterOwnedInfo& info);
  duckdb::idx_t OwnTablespace(duckdb::ClientContext& context,
                              duckdb::CatalogTransaction at);

  std::shared_ptr<DatabaseDirectory> _directory;
  CatalogSnapshots _snapshots{*this};
  EntrySet _servers{true, _oids, 0, true};
  EntrySet _subscriptions{true, _oids, 0, true};
  EntrySet _wrappers{true, _oids};
  bool _durable;
  std::unique_ptr<ForeignLog> _foreign;
  std::atomic_bool _detached{false};
};

std::vector<std::shared_ptr<duckdb::AttachedDatabase>> SereneDBDatabases(
  duckdb::DatabaseManager& manager);

void SyncSubscriptionsOwnedBy(duckdb::ClientContext& context,
                              duckdb::idx_t owner);

void ForEachSearchStorage(
  SereneDBCatalog& catalog, absl::FunctionRef<void(SearchTableEntry&)> table,
  std::optional<absl::FunctionRef<void(InvertedIndexEntry&)>> index);

std::vector<std::shared_ptr<search::Store>> SearchTableStorages(
  SereneDBCatalog& catalog);

duckdb::optional_ptr<SereneDBCatalog> DefaultSereneDBCatalog(
  duckdb::ClientContext& context);

bool IsSereneDB(duckdb::Catalog& catalog);

void ThrowIfReadOnly(const duckdb::Catalog& catalog, const auto&... command) {
  if (catalog.GetAttached().IsReadOnly()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
                    ERR_MSG("cannot run ", command..., " on database \"",
                            catalog.GetName().GetIdentifierName(),
                            "\": it is attached read-only"));
  }
}

}  // namespace sdb::catalog
