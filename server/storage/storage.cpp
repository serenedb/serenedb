////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#include "storage/storage.h"

#include <absl/flags/flag.h>

#include <exception>
#include <filesystem>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/log.hpp>
#include <string>
#include <system_error>
#include <utility>

#include "backup/pg_control.h"
#include "catalog/boot.h"
#include "catalog/database_directory.h"
#include "catalog/transaction.h"
#include "network/pg/hba.h"
#include "network/pg/ident_map.h"
#include "search/wal_recovery.h"
#include "server/utils/lifecycle.h"

ABSL_FLAG(std::string, server_directory, "serenedb-data",
          "Path to the server directory. A positional argument, if given, "
          "takes precedence.");

ABSL_FLAG(std::string, hba_config, "",
          "Path to the host-based authentication config file. Empty (the "
          "default) uses <server directory>/pg_hba.conf; a relative path is "
          "resolved against the server directory.");

ABSL_FLAG(std::string, ident_config, "",
          "Path to the user name map file (pg_ident.conf syntax). Empty (the "
          "default) uses <server directory>/pg_ident.conf; a relative path is "
          "resolved against the server directory.");

ABSL_FLAG(std::string, wal_directory, "",
          "Local directory for the write-ahead log (WAL) of the commits since "
          "the last snapshot. Empty uses <server directory>/wal; a server "
          "directory on an object store needs it.");

ABSL_FLAG(std::string, temp_directory, "",
          "Local directory for the temporary files of queries that spill to "
          "disk and the copies of evicted blocks of object store files, which "
          "the server reads again after a restart. Empty uses <server "
          "directory>/temp; a server directory on an object store needs it.");

ABSL_FLAG(std::string, max_temp_directory_size, "",
          "The most disk space the temporary directory may take, such as "
          "100GiB; queries that spill remove copies of evicted blocks to make "
          "room. Empty "
          "is 90% of the disk space available where it lies.");

ABSL_FLAG(bool, require_existing, false,
          "Refuse to start when the server directory holds no server, "
          "instead of creating a new one.");

ABSL_FLAG(std::string, abandon_wal, "",
          "The id of a lost WAL directory that owns a server directory on an "
          "object store: the server starts from its last snapshot, and the "
          "commits that only that WAL holds are lost.");

namespace sdb {
namespace {

void RequireLocal(std::string_view flag, std::string_view value,
                  std::string_view directory) {
  if (value.empty()) {
    SDB_FATAL(GENERAL, "the server directory '", directory,
              "' is on an object store, so --", flag,
              " has to name a local directory");
  }
  if (duckdb::Path::IsRemote(value)) {
    SDB_FATAL(GENERAL, "--", flag, " '", value,
              "' has to name a local directory");
  }
}

}  // namespace

catalog::ServerDirectory ReadServerDirectory() {
  auto directory =
    lifecycle::ResolveServerDir(absl::GetFlag(FLAGS_server_directory));
  auto temp = absl::GetFlag(FLAGS_temp_directory);
  if (directory.empty()) {
    return {.temp = std::move(temp)};
  }
  auto wal = absl::GetFlag(FLAGS_wal_directory);
  if (wal.empty()) {
    wal = catalog::ServerDirectory::DefaultWal(directory);
  }
  if (temp.empty()) {
    temp = catalog::ServerDirectory::DefaultTemp(directory);
  }
  return {
    .directory = std::move(directory),
    .wal = std::move(wal),
    .temp = std::move(temp),
  };
}

StorageConfig ReadStorageConfig() {
  auto& fs = catalog::StorageFileSystem();
  StorageConfig config{
    .layout = ReadServerDirectory(),
    .require_existing = absl::GetFlag(FLAGS_require_existing),
    .abandon_wal = absl::GetFlag(FLAGS_abandon_wal),
  };
  const auto& directory = config.layout.directory;
  if (duckdb::Path::IsRemote(directory)) {
    RequireLocal("wal_directory", absl::GetFlag(FLAGS_wal_directory),
                 directory);
    RequireLocal("temp_directory", absl::GetFlag(FLAGS_temp_directory),
                 directory);
  } else {
    if (duckdb::Path::IsRemote(config.layout.wal)) {
      RequireLocal("wal_directory", config.layout.wal, directory);
    }
    if (duckdb::Path::IsRemote(config.layout.temp)) {
      RequireLocal("temp_directory", config.layout.temp, directory);
    }
  }
  const auto resolve = [&](std::string path, std::string_view name) {
    if (path.empty()) {
      return fs.JoinPath(directory, std::string{name});
    }
    return fs.IsPathAbsolute(path) ? path : fs.JoinPath(directory, path);
  };
  config.hba_config = resolve(absl::GetFlag(FLAGS_hba_config), "pg_hba.conf");
  config.ident_config =
    resolve(absl::GetFlag(FLAGS_ident_config), "pg_ident.conf");
  return config;
}

Storage::Storage(irs::Runtime& runtime, const StorageConfig& config)
  : _runtime{runtime}, _search{runtime}, _layout{config.layout} {
  if (!config.layout.InMemory()) {
    Lock(config.layout);
    network::pg::hba::SetHbaConfig(config.hba_config);
    network::pg::hba::SetIdentConfig(config.ident_config);
  }
  try {
    catalog::InitCatalog({.default_database = config.default_database,
                          .require_existing = config.require_existing,
                          .abandon_wal = config.abandon_wal,
                          .wal_owner = _wal_owner ? &*_wal_owner : nullptr,
                          .temp_owner = _temp_owner ? &*_temp_owner : nullptr});
    _search.Start();
  } catch (...) {
    Close();
    throw;
  }
  _state = State::kRunning;
}

Storage::~Storage() { Close(); }

void Storage::Lock(const catalog::ServerDirectory& layout) {
  auto& fs = catalog::StorageFileSystem();
  const auto& directory = layout.directory;
  const auto create = [&](const std::string& path) {
    bool created = false;
    try {
      created = fs.CreateDirectoryExtended(
        path,
        {.mode = duckdb::CreateDirectoryMode::RECURSIVE, .owner_only = true});
    } catch (const std::exception& e) {
      SDB_FATAL(GENERAL, "Unable to create directory '", path,
                "': ", duckdb::ErrorData{e}.RawMessage());
    }
    return created;
  };
  const auto take = [](const std::string& path) {
    auto lock = FileLock::Take(path, FileLock::Mode::Exclusive);
    if (!lock.ok()) {
      SDB_FATAL(GENERAL, lock.status().message());
    }
    return std::move(*lock);
  };
  const bool remote = duckdb::Path::IsRemote(directory);
  if (!remote) {
    if (create(directory)) {
      SDB_INFO(STARTUP, "Created server directory: ", directory);
    }
    try {
      _lock = take(backup::OpenPgVersion(directory));
    } catch (const std::exception& e) {
      SDB_FATAL(GENERAL, "Unable to open '",
                fs.JoinPath(directory, backup::kPgVersionFile),
                "': ", duckdb::ErrorData{e}.RawMessage());
    }
  }
  const auto lock_owner = [&](const std::string& path) {
    create(path);
    try {
      return catalog::LockOwner(path);
    } catch (const std::exception& e) {
      SDB_FATAL(GENERAL, duckdb::ErrorData{e}.RawMessage());
    }
  };
  _wal_owner = lock_owner(layout.wal);
  if (!layout.temp.empty()) {
    create(layout.temp);
    if (std::error_code ec;
        std::filesystem::equivalent(layout.wal, layout.temp, ec)) {
      SDB_FATAL(GENERAL,
                "the WAL directory and the temporary directory are "
                "both '",
                layout.temp,
                "': give --wal_directory and --temp_directory different "
                "directories");
    }
    _temp_owner = lock_owner(layout.temp);
  }
}

bool Storage::Close() noexcept {
  const auto state = std::exchange(_state, State::kClosed);
  if (state == State::kClosed) {
    return true;
  }
  const bool handover =
    state == State::kRunning && lifecycle::HandoverRequested();
  if (handover) {
    search::MaterializeOrphanedVersions();
  }
  _runtime.RequestStop();
  _search.Stop();
  _runtime.Background().Drain();
  auto& transactions = catalog::Transactions::Get();
  bool closed = true;
  std::optional<catalog::Transactions::Checkpoint> final;
  if (handover) {
    try {
      final = transactions.CaptureFinalCheckpoint();
    } catch (const std::exception& ex) {
      SDB_ERROR(GENERAL, "the checkpoint of the stop failed: ",
                duckdb::ErrorData{ex}.RawMessage());
      closed = false;
    }
  }
  auto& databases = duckdb::DatabaseManager::Get(_runtime.Db());
  if (final) {
    try {
      for (const auto& db : databases.GetDatabases()) {
        if (!db->IsSystem()) {
          db->Close();
        }
      }
      if (transactions.WriteFinalCheckpoint(std::move(*final),
                                            catalog::StorageTidy())) {
        catalog::ReleaseServerOwner(_layout);
      } else {
        SDB_ERROR(GENERAL,
                  "the stop did not hand the server over: index files no "
                  "longer in use could not be removed, as the warnings before "
                  "this one say, so ",
                  catalog::kOwnerFile,
                  " stays and the next start needs this WAL directory");
        closed = false;
      }
    } catch (const std::exception& ex) {
      SDB_ERROR(GENERAL, "the checkpoint of the stop failed: ",
                duckdb::ErrorData{ex}.RawMessage());
      closed = false;
    }
  }
  try {
    databases.ResetDatabases();
    if (final) {
      transactions.Close();
    } else {
      catalog::CloseLog();
    }
  } catch (const std::exception& ex) {
    SDB_ERROR(GENERAL, "closing the databases failed: ",
              duckdb::ErrorData{ex}.RawMessage());
    transactions.Close();
    closed = false;
  }
  return closed;
}

}  // namespace sdb
