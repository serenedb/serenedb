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

#include "catalog/foreign_database.h"

#include <absl/algorithm/container.h>

#include <duckdb/common/file_system.hpp>
#include <duckdb/common/query_context.hpp>
#include <duckdb/parallel/task_executor.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <filesystem>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "backup/backup_label.h"
#include "backup/pg_control.h"
#include "catalog/boot.h"
#include "catalog/database_directory.h"
#include "catalog/log.h"
#include "catalog/record.h"
#include "catalog/schema.h"
#include "search/store.h"

namespace sdb::catalog {
namespace {

constexpr std::string_view kDatabaseOption = "database";
constexpr std::string_view kDefaultDatabase = "postgres";

std::string DatabaseName(const duckdb::AttachOptions& options) {
  std::string name{kDefaultDatabase};
  for (const auto& [key, value] : options.options) {
    if (key != kDatabaseOption) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
        ERR_MSG("invalid option \"", key, "\""),
        ERR_HINT("A SereneDB server directory takes the options path and ",
                 kDatabaseOption, "."));
    }
    name = value.ToString();
  }
  return name;
}

void OpenForeignStore(search::Store& store, const duckdb::CatalogEntry& entry) {
  if (!store.Opened()) {
    store.Open();
  }
  if (store.Absent()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
                    ERR_MSG("the directory \"", store.Path(), "\" of ",
                            entry.name.GetIdentifierName(), " (oid ", entry.oid,
                            ") is missing"));
  }
}

}  // namespace

duckdb::unique_ptr<duckdb::Catalog> AttachForeignDatabase(
  duckdb::ClientContext& context, duckdb::AttachedDatabase& db,
  const duckdb::AttachInfo& info, duckdb::AttachOptions& options) {
  const auto name = DatabaseName(options);
  std::error_code ec;
  const auto root = std::filesystem::canonical(info.path, ec).string();
  if (ec) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
                    ERR_MSG("could not open server directory \"", info.path,
                            "\": ", ec.message()));
  }
  auto& fs = duckdb::FileSystem::GetFileSystem(context);
  const ServerDirectory layout{root, ServerDirectory::DefaultWal(root)};
  auto lock = FileLock::Take(fs.JoinPath(root, backup::kPgVersionFile),
                             FileLock::Mode::Shared);
  auto snapshot = layout.SnapshotPath();
  auto wal = layout.WalDir();
  if (const auto label_path = fs.JoinPath(root, backup::kBackupLabelFile);
      fs.FileExists(label_path)) {
    const auto label = backup::ParseBackupLabel(irs::ReadWhole<std::string>(
      duckdb::QueryContext{context}, fs, label_path));
    if (!label.ok()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATA_CORRUPTED),
        ERR_MSG("cannot use \"", label_path, "\": ", label.status().message()));
    }
    snapshot = fs.JoinPath(layout.BackupsDir(), label->cut.snapshot);
    wal.clear();
    const auto identity = Log::ReadIdentity(fs, snapshot);
    if (identity && identity->server_id != label->server_id) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATA_CORRUPTED),
        ERR_MSG("the backup belongs to another server: \"", label_path,
                "\": it names the server ", label->server_id.Hex(),
                ", its snapshot the server ", identity->server_id.Hex()));
    }
  }
  if (!Log::HasSnapshot(fs, snapshot) || absl::IsNotFound(lock.status())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FILE),
      ERR_MSG("\"", info.path, "\" is not a SereneDB server directory"));
  }
  if (!lock.ok()) {
    THROW_SQL_ERROR(
      ERR_CODE(absl::IsFailedPrecondition(lock.status()) ? ERRCODE_OBJECT_IN_USE
                                                         : ERRCODE_IO_ERROR),
      ERR_MSG("could not attach \"", info.path,
              "\": ", lock.status().message()));
  }
  ForeignLog foreign{
    .dir = std::move(wal),
    .snapshot = std::move(snapshot),
    .lock = std::move(*lock),
  };
  LoggedDatabases databases;
  Log::Read(fs, foreign.dir, foreign.snapshot,
            [&](std::span<uint8_t> payload, duckdb::StorageVersion) {
              ReadDatabases(context, CatalogPart(payload), databases);
            });
  const auto it = absl::c_find_if(databases, [&](const auto& database) {
    return database.second.GetIdentifierName() == name;
  });
  if (it == databases.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
      ERR_MSG("database \"", name, "\" does not exist in \"", info.path, "\""));
  }
  foreign.database = it->first;
  return duckdb::make_uniq<SereneDBCatalog>(
    db, std::make_shared<DatabaseDirectory>(layout.StoreDir()),
    std::move(foreign));
}

void ReplayForeignDatabase(duckdb::ClientContext& context,
                           SereneDBCatalog& catalog,
                           const ForeignLog& foreign) {
  const auto target = [&](duckdb::idx_t id) -> BaseCatalog* {
    return id == foreign.database ? &catalog : nullptr;
  };
  Log::Read(duckdb::FileSystem::GetFileSystem(context), foreign.dir,
            foreign.snapshot,
            [&](std::span<uint8_t> payload, duckdb::StorageVersion version) {
              ReplayRecord(context, target, payload, version);
            });
  const auto transaction = catalog.GetCatalogTransaction(context);
  const auto recover = [&](search::Store& store,
                           const duckdb::CatalogEntry& entry) {
    OpenForeignStore(store, entry);
    duckdb::TaskExecutor executor{duckdb::TaskScheduler::GetScheduler(context)};
    store.ScheduleRecovery(context, executor);
    executor.WorkOnTasks();
    store.FinishReplay();
  };
  catalog.ScanSchemas(context, [&](duckdb::SchemaCatalogEntry& schema) {
    auto& own = schema.Cast<Schema>();
    own.Scan(transaction, duckdb::CatalogType::TABLE_ENTRY,
             [&](duckdb::CatalogEntry& entry) {
               if (IsSearchTable(entry)) {
                 recover(*entry.Cast<SearchTableEntry>().Storage(), entry);
               }
             });
    own.Scan(transaction, duckdb::CatalogType::INDEX_ENTRY,
             [&](duckdb::CatalogEntry& entry) {
               if (auto* index = dynamic_cast<InvertedIndexEntry*>(&entry);
                   index && index->Storage()) {
                 recover(*index->Storage(), entry);
               }
             });
  });
}

}  // namespace sdb::catalog
