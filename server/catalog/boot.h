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

#include <absl/status/status.h>

#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/storage/storage_extension.hpp>
#include <iresearch/transaction/transaction_manager.hpp>
#include <memory>
#include <string>
#include <string_view>

#include "catalog/database_directory.h"

namespace duckdb {

class AttachedDatabase;
class Catalog;
class ClientContext;
struct AttachInfo;
struct DBConfig;

}  // namespace duckdb
namespace sdb::catalog {

struct ServerDirectory {
  static std::string DefaultWal(std::string_view directory);
  static std::string DefaultTemp(std::string_view directory);

  bool InMemory() const noexcept { return directory.empty(); }
  bool Remote() const;
  std::string SnapshotPath() const;
  std::string StoreDir() const;
  std::string BackupsDir() const;
  std::string_view KindOf(const std::string& path) const;

  std::string directory;
  std::string wal;
  std::string temp;
};

struct CatalogStart {
  bool default_database = true;
  bool require_existing = false;
  std::string abandon_wal;
  LockedOwner* wal_owner = nullptr;
  LockedOwner* temp_owner = nullptr;
};

void Attach(duckdb::ClientContext& context, duckdb::AttachInfo& info,
            std::string_view type, duckdb::AccessMode access_mode,
            duckdb::AttachVisibility visibility,
            duckdb::optional_idx foreign_server);

std::unique_ptr<duckdb::TransactionManager> CreateTransactionManager(
  duckdb::optional_ptr<duckdb::StorageExtensionInfo> info,
  duckdb::AttachedDatabase& db, duckdb::Catalog& catalog);

duckdb::InternalCatalog CreateInternalCatalog(duckdb::AttachedDatabase& db,
                                              const ServerDirectory& layout);

void InitCatalog(const CatalogStart& start);

absl::Status FinishRemovals();
void CloseLog();

void ReleaseServerOwner(const ServerDirectory& layout);

}  // namespace sdb::catalog
