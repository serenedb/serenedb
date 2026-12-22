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

#include "server/catalog/entry/database.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/permissions.hpp"
#include "iresearch/utils/constants.hpp"
#include "server/parser/parsed_data/alter_table_info.hpp"
#include "server/parser/parsed_data/create_replication_origin_info.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/static_strings.hpp"
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "server/catalog/store/base_catalog.hpp"
#include "server/catalog/store/boot.hpp"
#include "server/catalog/store/database_directory.hpp"
#include "server/catalog/entry/role_helpers.hpp"
#include "server/catalog/entry/tablespace.hpp"
#include "server/catalog/store/snapshot.hpp"
#include "server/catalog/store/transaction.hpp"

namespace sdb::catalog {

class ClusterCatalog final : public BaseCatalog {
 public:
  ClusterCatalog(duckdb::AttachedDatabase& db, ServerDirectory layout)
    : BaseCatalog{db, false},
      _layout{std::move(layout)},
      _roles{true, _oids, 0, true},
      _databases{true, _oids, 0, true},
      _origins{true, _oids},
      _tablespaces{true, _oids},
      _temporary_secrets{true, _oids},
      _persistent_secrets{true, _oids} {}

  void Initialize(bool load_builtin) final;

  std::optional<duckdb::Identifier> GetDefaultSchema() const final {
    return duckdb::Identifier{irs::StaticStrings::kPgCatalogSchema};
  }

  std::string GetCatalogType() final { return "cluster"; }
  bool InMemory() final { return true; }
  std::string GetDBPath() final { return {}; }
  static constexpr duckdb::idx_t kRecordId = 0;

  bool Durable() const final { return true; }
  duckdb::idx_t RecordId() const final { return kRecordId; }

  const ServerDirectory& Layout() const noexcept { return _layout; }

  EntrySet* FindSet(duckdb::CatalogType type) final;

  void Bootstrap(duckdb::ClientContext& context, bool default_database);

  void Alter(duckdb::CatalogTransaction transaction,
             duckdb::AlterInfo& info) final;
  void ScanOwned(
    duckdb::CatalogTransaction transaction,
    const std::function<void(duckdb::CatalogEntry&)>& callback) final;
  void ReassignOwned(duckdb::CatalogTransaction transaction,
                     const duckdb::AlterOwnedInfo& info);
  void DropOwned(duckdb::CatalogTransaction transaction,
                 const duckdb::AlterOwnedInfo& info);

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateRole(
    duckdb::CatalogTransaction transaction, duckdb::CreateRoleInfo& info) final;
  void DropRole(duckdb::CatalogTransaction transaction,
                const duckdb::DropInfo& info) final;

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateDatabase(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateDatabaseInfo& info) final;
  void DropDatabase(duckdb::CatalogTransaction transaction,
                    duckdb::DropInfo& info) final;

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateReplicationOrigin(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateReplicationOriginInfo& info);
  void DropReplicationOrigin(duckdb::CatalogTransaction transaction,
                             duckdb::DropInfo& info);

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateTablespace(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateTablespaceInfo& info) final;
  void DropTablespace(duckdb::CatalogTransaction transaction,
                      duckdb::DropInfo& info) final;
  TablespaceCatalogEntry& Tablespace(duckdb::CatalogTransaction transaction,
                                     duckdb::idx_t oid);
  TablespaceCatalogEntry& Tablespace(duckdb::CatalogTransaction transaction,
                                     const duckdb::Identifier& name);
  std::string TablespaceDirectoryOf(duckdb::CatalogTransaction transaction,
                                    duckdb::idx_t oid);
  std::vector<std::string> TablespaceDirs(
    duckdb::CatalogTransaction transaction);

  void ReplayCreate(duckdb::ClientContext& context,
                    std::unique_ptr<duckdb::CreateInfo> info) final;
  void ReplayDrop(duckdb::ClientContext& context,
                  duckdb::CatalogEntry& entry) final;

  void OnCommit() final;
  void PublishSecurity();
  void DropDatabaseStorage(duckdb::idx_t database);

  CatalogSnapshots& Snapshots() noexcept { return _snapshots; }
  EntrySet& Secrets(bool persistent) noexcept {
    return persistent ? _persistent_secrets : _temporary_secrets;
  }

 private:
  std::shared_ptr<DatabaseDirectory> DirectoryOf(
    duckdb::CatalogTransaction transaction,
    const duckdb::DatabaseEntry& database);
  void PrepareDatabaseAlter(duckdb::CatalogTransaction transaction,
                            const duckdb::AlterDatabaseSettingsInfo& alter);
  void ApplyAlter(duckdb::CatalogTransaction transaction,
                  duckdb::AlterInfo& info);
  void AlterRole(duckdb::CatalogTransaction transaction,
                 duckdb::AlterRoleInfo& info);
  void PrepareRoleAlter(duckdb::CatalogTransaction transaction,
                        duckdb::AlterRoleInfo& alter);
  void RevokeMembership(duckdb::CatalogTransaction transaction,
                        duckdb::AlterRoleInfo& alter);

  ServerDirectory _layout;
  EntrySet _roles;
  EntrySet _databases;
  EntrySet _origins;
  EntrySet _tablespaces;
  EntrySet _temporary_secrets;
  EntrySet _persistent_secrets;
  CatalogSnapshots _snapshots{*this};
  absl::Mutex _directories_mutex;
  irs::containers::FlatHashMap<duckdb::idx_t,
                               std::shared_ptr<DatabaseDirectory>>
    _directories ABSL_GUARDED_BY(_directories_mutex);
};

ClusterCatalog& ClusterOf(duckdb::ClientContext& context);
ClusterCatalog& ClusterOf(duckdb::DatabaseInstance& db);
ClusterCatalog& ClusterOf();

std::shared_ptr<const duckdb::SecuritySnapshot> RolesOf(
  duckdb::ClientContext* context);

template<typename Entry>
bool ReadEntry(std::string_view name, const auto& read) {
  auto& cluster = ClusterOf();
  const CommittedView view;
  const auto entry =
    cluster.Set(Entry::Type)
      .Get(view.Transaction(cluster.GetDatabase()), duckdb::Identifier{name});
  if (!entry) {
    return false;
  }
  read(entry->template Cast<Entry>());
  return true;
}

}  // namespace sdb::catalog
