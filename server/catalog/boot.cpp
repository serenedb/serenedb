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

#include "catalog/boot.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <filesystem>
#include <iresearch/catalog/catalog_entry/macro_catalog_entry.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/attach_info.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/temporary_file_manager.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "backup/pg_control.h"
#include "backup/restore.h"
#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/database_directory.h"
#include "catalog/entry/foreign_server.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "catalog/log.h"
#include "catalog/pins.h"
#include "catalog/record.h"
#include "catalog/transaction.h"
#include "pg/catalog/oids.h"
#include "search/store.h"
#include "search/wal_recovery.h"

namespace sdb::catalog {
namespace {

constexpr std::string_view kWalDir = "wal";
constexpr std::string_view kTempDir = "temp";
constexpr std::string_view kSnapshotFile = "snapshot";
constexpr std::string_view kBackupsDir = "backups";

std::optional<UniqueId> ReadServerOwner(duckdb::FileSystem& fs,
                                        const ServerDirectory& layout) {
  const auto path = fs.JoinPath(layout.directory, kOwnerFile);
  const auto content =
    irs::TryReadWhole<std::string>(duckdb::QueryContext{}, fs, path);
  if (!content) {
    return std::nullopt;
  }
  auto owner = UniqueId::FromBytes(*content);
  if (!owner) {
    SDB_FATAL(STARTUP, "'", path,
              "' is damaged: it must hold the last 16 bytes of the ",
              kOwnerFile, " file of a WAL directory, the id of that directory");
  }
  return owner;
}

void TakeServerOwner(duckdb::FileSystem& fs, const ServerDirectory& layout,
                     const UniqueId& wal_id, bool replace) {
  const auto path = fs.JoinPath(layout.directory, kOwnerFile);
  try {
    if (replace) {
      irs::WriteWhole(fs, path, wal_id.Bytes(), true);
      return;
    }
    const auto file =
      fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                          duckdb::FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
    auto bytes = wal_id.Bytes();
    file->Write(duckdb::QueryContext{}, bytes.data(), bytes.size(), 0);
    file->Close();
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, "could not take the server directory '",
              layout.directory, "' for the WAL directory ", wal_id.Hex(), ": ",
              duckdb::ErrorData{e}.RawMessage());
  }
}

std::string WalOwner(const UniqueId& server_id, const UniqueId& wal_id,
                     bool first_start) {
  auto content = absl::StrCat(server_id.Bytes(), wal_id.Bytes());
  if (first_start) {
    absl::StrAppend(&content, wal_id.Bytes());
  }
  return content;
}

enum class WalClaim : uint8_t {
  kContinue,
  kCreate,
  kRestore,
};

UniqueId ClaimWal(LockedOwner& owner, const ServerDirectory& layout,
                  const UniqueId& server_id, WalClaim claim) {
  const bool fresh = claim != WalClaim::kContinue;
  if (owner.content.empty()) {
    const auto wal_id = UniqueId::New();
    WriteOwner(owner, WalOwner(server_id, wal_id, fresh));
    return wal_id;
  }
  std::string_view content = owner.content;
  const bool first_start = content.size() == 3 * UniqueId::kBytes &&
                           content.substr(UniqueId::kBytes, UniqueId::kBytes) ==
                             content.substr(2 * UniqueId::kBytes);
  if (first_start) {
    content.remove_suffix(UniqueId::kBytes);
  }
  const auto server = UniqueId::FromBytes(content.substr(0, UniqueId::kBytes));
  const auto wal = content.size() == 2 * UniqueId::kBytes
                     ? UniqueId::FromBytes(content.substr(UniqueId::kBytes))
                     : std::nullopt;
  if (content.size() == UniqueId::kBytes) {
    SDB_FATAL(STARTUP, "'", owner.path,
              "' names a server and no WAL directory, as the ", kOwnerFile,
              " of a tablespace location or a temporary directory does: "
              "give --wal_directory a directory of its own");
  }
  if (!server || !wal) {
    SDB_FATAL(STARTUP, "'", owner.path, "' is damaged");
  }
  if (claim == WalClaim::kRestore && !first_start) {
    SDB_FATAL(STARTUP, "the WAL directory '", layout.wal,
              "' holds the WAL of the server ", server->Hex(),
              ", which restoring the backup in '", layout.directory,
              "' would drop: give the restore an empty WAL directory");
  }
  if (*server != server_id) {
    if (!first_start || !fresh) {
      SDB_FATAL(STARTUP, "the WAL directory '", layout.wal,
                "' belongs to the server ", server->Hex(), ", and '",
                layout.directory, "' holds the server ", server_id.Hex());
    }
    SDB_INFO(STARTUP, "taking the WAL directory '", layout.wal,
             "' from the server ", server->Hex(),
             ", whose first start wrote no snapshot");
  }
  if (*server != server_id || first_start != fresh) {
    WriteOwner(owner, WalOwner(server_id, *wal, fresh));
  }
  return *wal;
}

void ClaimTemp(LockedOwner& owner, const ServerDirectory& layout,
               const UniqueId& server_id) {
  const auto self = server_id.Bytes();
  const bool own = owner.content == self;
  if (!own && !owner.content.empty()) {
    SDB_INFO(STARTUP,
             "removing what another server left in the temporary "
             "directory '",
             layout.temp, "'");
  }
  duckdb::TemporaryDirectoryHandle::RemoveLeftovers(irs::Runtime::Get().Db(),
                                                    layout.temp, own);
  if (!own) {
    WriteOwner(owner, self);
  }
}

Log::Identity NewIdentity() {
  return {.server_id = UniqueId::New(), .mock_nonce = backup::NewMockNonce()};
}

void AdoptIdentity(const Log::Identity& identity, const ServerDirectory& layout,
                   bool fresh) {
  try {
    backup::PositionSource::Instance().Adopt(
      layout.Remote() ? std::string{} : layout.directory, identity.server_id,
      identity.mock_nonce, fresh);
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, duckdb::ErrorData{e}.RawMessage());
  }
}

struct LiveStorage {
  search::Store* storage;
  const duckdb::CatalogEntry* entry;
};

struct StoreListing {
  std::string directory;
  std::vector<std::string> files;
  uint64_t top_segment = 0;
};

std::vector<StoreListing> ListStores(std::vector<std::string> directories) {
  std::vector<StoreListing> listings(directories.size());
  irs::ParallelFor(
    irs::IoWorkers(irs::Runtime::Get().Db()), directories.size(),
    [&](size_t i) {
      auto& listing = listings[i];
      listing.directory = std::move(directories[i]);
      try {
        StorageFileSystem().ListFiles(
          listing.directory,
          [&](duckdb::OpenFileInfo& info) {
            uint64_t id = 0;
            if (!duckdb::FileSystem::IsDirectory(info) &&
                irs::ParseSegmentId(info.path, id)) {
              listing.top_segment = std::max(listing.top_segment, id);
              listing.files.push_back(std::move(info.path));
            }
          },
          nullptr, {.strict = true});
      } catch (const std::exception& e) {
        SDB_FATAL(STARTUP, "cannot list directory '", listing.directory,
                  "': ", duckdb::ErrorData{e}.RawMessage());
      }
    });
  for (const auto& listing : listings) {
    irs::ReserveSegmentId(*SegmentIds(), listing.top_segment);
  }
  return listings;
}

bool RemoveOrphans(std::span<const StoreListing> listings,
                   std::span<const LiveStorage> live) {
  irs::containers::FlatHashMap<std::string_view,
                               irs::containers::FlatHashSet<std::string>>
    owned;
  for (const auto& one : live) {
    one.storage->CollectFiles(owned[one.storage->Path()]);
  }
  auto& pins = Pins::Get();
  bool removed = true;
  for (const auto& listing : listings) {
    const auto& keep = owned[listing.directory];
    std::vector<std::string> orphans;
    for (const auto& file : listing.files) {
      uint64_t id = 0;
      if (keep.contains(file) ||
          (irs::ParseSegmentId(file, id) &&
           pins.ParkIfHeld(listing.directory, id, std::span{&file, 1}))) {
        continue;
      }
      orphans.push_back(file);
    }
    removed =
      irs::RemoveIndexFiles(StorageFileSystem(), listing.directory, orphans) &&
      removed;
  }
  return removed;
}

enum class WalStart : uint8_t {
  kContinue,
  kEmpty,
  kAtSnapshot,
};

enum class OwnerStart : uint8_t {
  kKept,
  kTaken,
  kReplaced,
};

struct ServerStart {
  Log::Identity identity;
  UniqueId wal_id;
  bool created = false;
  WalStart wal = WalStart::kContinue;
  OwnerStart owner = OwnerStart::kKept;
};

void RestoreBackup(const ServerDirectory& layout, const CatalogStart& start,
                   const backup::BackupCopy& copy, const ServerStart& opened) {
  backup::Restore(layout, copy);
  SDB_ASSERT(start.wal_owner);
  WriteOwner(*start.wal_owner,
             WalOwner(opened.identity.server_id, opened.wal_id, false));
}

ServerStart OpenServer(duckdb::FileSystem& fs, const ServerDirectory& layout,
                       const CatalogStart& start) {
  ServerStart opened;
  const bool remote = layout.Remote();
  const auto restore = backup::FindRestore(layout);
  std::optional<Log::Head> stored;
  try {
    stored = restore ? Log::Head{.identity = restore->identity}
                     : Log::ReadHead(fs, layout.SnapshotPath());
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, duckdb::ErrorData{e}.RawMessage());
  }
  opened.created = !stored;
  if (opened.created) {
    if (start.require_existing) {
      SDB_FATAL(STARTUP, "'", layout.directory,
                "' holds no server, and --require_existing refuses to "
                "create one");
    }
    if (HoldsFiles(fs, layout.StoreDir())) {
      SDB_FATAL(STARTUP, "'", layout.directory,
                "' holds segments but no snapshot: refusing to start an "
                "empty server over them");
    }
    opened.wal = WalStart::kEmpty;
  }
  opened.identity = opened.created ? NewIdentity() : stored->identity;
  try {
    if (start.wal_owner) {
      auto claim = opened.created ? WalClaim::kCreate : WalClaim::kContinue;
      if (restore && (remote || std::filesystem::canonical(layout.wal) !=
                                  std::filesystem::canonical(layout.directory) /
                                    kWalDir)) {
        claim = WalClaim::kRestore;
      }
      opened.wal_id =
        ClaimWal(*start.wal_owner, layout, opened.identity.server_id, claim);
    }
    if (start.temp_owner) {
      ClaimTemp(*start.temp_owner, layout, opened.identity.server_id);
    }
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, duckdb::ErrorData{e}.RawMessage());
  }
  if (!remote) {
    if (restore) {
      RestoreBackup(layout, start, *restore, opened);
    }
    return opened;
  }
  const auto owner = ReadServerOwner(fs, layout);
  if (!owner) {
    const auto owner_path = fs.JoinPath(layout.directory, kOwnerFile);
    if (!restore && stored && !stored->clean) {
      SDB_FATAL(STARTUP, "the server directory '", layout.directory,
                "' has no ", kOwnerFile,
                ", and its snapshot needs the WAL directory that wrote it: "
                "write the last 16 bytes of the ",
                kOwnerFile, " file of that WAL directory to '", owner_path,
                "' and start the server with that WAL directory");
    }
    if (!restore && stored) {
      if (opened.wal_id.Hex() == start.abandon_wal) {
        SDB_WARN(STARTUP, "starting '", layout.directory,
                 "' from its snapshot: the WAL directory ", opened.wal_id.Hex(),
                 " is cleared, with any commits it holds past the snapshot");
      } else {
        bool past = false;
        try {
          past = Log::HoldsPast(fs, layout.wal, *stored, &ChangesNothing);
        } catch (const std::exception& e) {
          SDB_FATAL(STARTUP, "the server directory '", layout.directory,
                    "' has no ", kOwnerFile, ", and its WAL directory '",
                    layout.wal,
                    "' can't be read: ", duckdb::ErrorData{e}.RawMessage(),
                    "; to drop what it holds, start with --abandon_wal=",
                    opened.wal_id.Hex());
        }
        if (past) {
          SDB_FATAL(STARTUP, "the server directory '", layout.directory,
                    "' has no ", kOwnerFile, ", and the WAL directory '",
                    layout.wal,
                    "' holds commits past its snapshot: when they are this "
                    "server's, write the last 16 bytes of '",
                    fs.JoinPath(layout.wal, kOwnerFile), "' to '", owner_path,
                    "' and start again; to drop them, start with "
                    "--abandon_wal=",
                    opened.wal_id.Hex());
        }
      }
    }
    opened.owner = OwnerStart::kTaken;
    if (!restore) {
      opened.wal = WalStart::kEmpty;
    }
  } else if (*owner != opened.wal_id) {
    if (!restore && owner->Hex() != start.abandon_wal) {
      SDB_FATAL(STARTUP, "the server directory '", layout.directory,
                "' belongs to the WAL directory ", owner->Hex(),
                ", which may hold commits its snapshot does not have: "
                "start the server with that WAL directory, or, when it is "
                "lost, start with --abandon_wal=",
                owner->Hex(), " and lose those commits");
    }
    if (!restore) {
      SDB_WARN(STARTUP, "starting '", layout.directory,
               "' from its snapshot without the WAL directory ", owner->Hex(),
               ": the commits only that WAL holds are lost");
    }
    opened.owner = OwnerStart::kReplaced;
    if (!opened.created) {
      opened.wal = WalStart::kAtSnapshot;
    }
  }
  if (restore) {
    RestoreBackup(layout, start, *restore, opened);
  }
  return opened;
}

void OpenStorages(SereneDBCatalog& catalog, std::vector<LiveStorage>& live) {
  const auto open = [&](search::Store& storage,
                        const duckdb::CatalogEntry& entry) {
    if (!storage.Opened()) {
      storage.Open();
    }
    live.push_back({&storage, &entry});
  };
  ForEachSearchStorage(
    catalog, [&](SearchTableEntry& table) { open(*table.Storage(), table); },
    [&](InvertedIndexEntry& index) { open(*index.Storage(), index); });
}

void AssignOverloadOids(duckdb::ClientContext& context, BaseCatalog& catalog) {
  auto& manager = duckdb::DatabaseManager::Get(catalog.GetDatabase());
  std::vector<std::unique_ptr<duckdb::CreateInfo>> definitions;
  catalog.ScanSchemas([&](Schema& schema) {
    for (const auto type : {duckdb::CatalogType::MACRO_ENTRY,
                            duckdb::CatalogType::TABLE_MACRO_ENTRY}) {
      schema.Scan(type, [&](duckdb::CatalogEntry& entry) {
        if (entry.type != type || &entry.ParentCatalog() != &catalog) {
          return;
        }
        auto& function = entry.Cast<duckdb::MacroCatalogEntry>();
        if (!function.internal) {
          if (absl::c_count_if(function.macros, [](const auto& overload) {
                return !overload->oid;
              }) > 1) {
            definitions.push_back(function.GetInfo());
          }
          return;
        }
        bool entry_oid = true;
        for (auto& overload : function.macros) {
          if (overload->oid || std::exchange(entry_oid, false)) {
            continue;
          }
          overload->oid = manager.NextOid();
          catalog.Oids().Alias({&overload->oid, 1}, function.oid);
        }
      });
    }
  });
  for (auto& definition : definitions) {
    context.RunFunctionInTransaction([&] {
      duckdb::ReplaceDefinitionInfo replace{std::move(definition)};
      catalog.Alter(context, replace);
    });
  }
}

void RequirePresent(std::span<const LiveStorage> live) {
  irs::containers::FlatHashSet<std::string_view> seen;
  std::vector<const LiveStorage*> first;
  for (const auto& one : live) {
    if (seen.insert(one.storage->Path()).second) {
      first.push_back(&one);
    }
  }
  std::vector<uint8_t> absent(first.size());
  irs::ParallelFor(irs::IoWorkers(irs::Runtime::Get().Db()), first.size(),
                   [&](size_t i) { absent[i] = first[i]->storage->Absent(); });
  for (size_t i = 0; i != first.size(); ++i) {
    if (absent[i]) {
      SDB_FATAL(STARTUP, "the directory '", first[i]->storage->Path(), "' of ",
                first[i]->entry->name.GetIdentifierName(), " (oid ",
                first[i]->entry->oid, ") is missing");
    }
  }
}

}  // namespace

std::string ServerDirectory::DefaultWal(std::string_view directory) {
  return duckdb::FileSystem::JoinPath(std::string{directory}, kWalDir);
}

std::string ServerDirectory::DefaultTemp(std::string_view directory) {
  return duckdb::FileSystem::JoinPath(std::string{directory}, kTempDir);
}

bool ServerDirectory::Remote() const {
  return !InMemory() && duckdb::Path::IsRemote(directory);
}

std::string ServerDirectory::SnapshotPath() const {
  return duckdb::FileSystem::JoinPath(directory, kSnapshotFile);
}

std::string ServerDirectory::StoreDir() const { return StoreDirOf(directory); }

std::string ServerDirectory::BackupsDir() const {
  return duckdb::FileSystem::JoinPath(directory, kBackupsDir);
}

std::string_view ServerDirectory::KindOf(const std::string& path) const {
  if (duckdb::Path::IsRemote(path)) {
    return {};
  }
  std::error_code ec;
  if (!wal.empty() && std::filesystem::equivalent(path, wal, ec)) {
    return "the WAL directory";
  }
  if (!temp.empty() && std::filesystem::equivalent(path, temp, ec)) {
    return "the temporary directory";
  }
  return {};
}

void Attach(duckdb::ClientContext& context, duckdb::AttachInfo& info,
            std::string_view type, duckdb::AccessMode access_mode,
            duckdb::AttachVisibility visibility,
            duckdb::optional_idx foreign_server) {
  duckdb::AttachOptions options{info.options, access_mode};
  options.db_type.assign(type);
  options.visibility = visibility;
  options.foreign_server = foreign_server;
  duckdb::DatabaseManager::Get(context).AttachDatabase(context, info, options);
}

std::unique_ptr<duckdb::TransactionManager> CreateTransactionManager(
  duckdb::optional_ptr<duckdb::StorageExtensionInfo>,
  duckdb::AttachedDatabase& db, duckdb::Catalog&) {
  return std::make_unique<TransactionManager>(db);
}

duckdb::InternalCatalog CreateInternalCatalog(duckdb::AttachedDatabase& db,
                                              const ServerDirectory& layout) {
  std::unique_ptr<duckdb::Catalog> catalog;
  if (db.IsSystem()) {
    catalog = std::make_unique<ClusterCatalog>(db, layout);
  } else {
    catalog = std::make_unique<SereneDBCatalog>(
      db, std::make_shared<DatabaseDirectory>(std::string{}), false);
  }
  return {.catalog = std::move(catalog),
          .transaction_manager = std::make_unique<TransactionManager>(db)};
}

void InitCatalog(const CatalogStart& start) {
  auto& instance = irs::Runtime::Get().Db();
  auto& cluster = ClusterOf(instance);
  const auto& layout = cluster.Layout();
  auto& fs = StorageFileSystem();
  ServerStart opened;
  if (!layout.InMemory()) {
    BeginStorageWork();
    opened = OpenServer(fs, layout, start);
    AdoptIdentity(opened.identity, layout, opened.created);
  }
  auto conn = irs::Runtime::Get().CreateConnection();
  auto& context = *conn->context;
  auto& transactions = Transactions::Get();
  bool clean = false;
  bool initialized = true;
  if (!layout.InMemory()) {
    auto log = std::make_unique<Log>(fs, layout.wal, layout.SnapshotPath());
    if (opened.wal == WalStart::kAtSnapshot) {
      Log::Discard(fs, layout.wal, layout.SnapshotPath());
    } else if (opened.wal == WalStart::kEmpty) {
      log->Clear();
    }
    const auto target = [&](duckdb::idx_t id) {
      return InstanceCatalog(context, id);
    };
    transactions.SetReplaying(true);
    const auto role = context.security.current_role_id;
    context.security.SetCurrentRole(context, duckdb::DConstants::INVALID_INDEX);
    const auto replayed = log->Replay(
      [&](std::span<uint8_t> payload, duckdb::StorageVersion version) {
        context.RunFunctionInTransaction(
          [&] { clean = ReplayRecord(context, target, payload, version); });
        return clean;
      },
      &CatalogPart);
    if (const auto oids = log->SnapshotOids(); oids != 0) {
      duckdb::DatabaseManager::Get(instance).ClaimOid(oids - 1);
    }
    transactions.SetReplaying(false);
    context.security.SetCurrentRole(context, role);
    initialized = replayed.snapshot;
    clean = opened.owner != OwnerStart::kReplaced && (clean || replayed.clean);
    try {
      Pins::Get().Load(fs, layout.BackupsDir());
    } catch (const std::exception& e) {
      SDB_FATAL(STARTUP, "cannot read the backups of '", layout.directory,
                "': ", duckdb::ErrorData{e}.RawMessage());
    }
    log->SetIdentity(opened.identity);
    if (opened.owner != OwnerStart::kKept) {
      TakeServerOwner(fs, layout, opened.wal_id,
                      opened.owner == OwnerStart::kReplaced);
    }
    if (opened.created || !layout.Remote()) {
      fs.CreateDirectoryExtended(
        layout.StoreDir(), {.mode = duckdb::CreateDirectoryMode::RECURSIVE,
                            .sync = true,
                            .owner_only = true});
    }
    SDB_ASSERT(!replayed.closed || clean);
    if (clean) {
      log->Append(StartupRecord());
    }
    transactions.Open(std::move(log));
  }
  context.RunFunctionInTransaction(
    [&] { cluster.Bootstrap(context, start.default_database); });
  cluster.PublishSecurity();
  if (layout.InMemory()) {
    return;
  }
  if (!initialized) {
    if (const auto status = transactions.TruncateLog(); !status.ok()) {
      SDB_FATAL(STARTUP, "cannot write the first snapshot of '",
                layout.directory, "': ", status.message());
    }
    SDB_ASSERT(start.wal_owner);
    WriteOwner(*start.wal_owner,
               WalOwner(opened.identity.server_id, opened.wal_id, false));
  }
  const auto attached =
    SereneDBDatabases(duckdb::DatabaseManager::Get(instance));
  for (const auto& db : attached) {
    AssignOverloadOids(context, db->GetCatalog().Cast<SereneDBCatalog>());
  }
  std::vector<LiveStorage> stores;
  for (const auto& db : attached) {
    OpenStorages(db->GetCatalog().Cast<SereneDBCatalog>(), stores);
  }
  RequirePresent(stores);
  std::vector<std::string> directories;
  irs::containers::FlatHashSet<std::string> locations;
  context.RunFunctionInTransaction([&] {
    auto tablespaces =
      cluster.TablespaceDirs(cluster.GetCatalogTransaction(context));
    directories.reserve(tablespaces.size());
    for (auto& tablespace : tablespaces) {
      directories.push_back(StoreDirOf(tablespace));
      if (tablespace != layout.directory) {
        locations.emplace(std::move(tablespace));
      }
    }
  });
  for (const auto& location : locations) {
    const bool remote = duckdb::Path::IsRemote(location);
    if (clean && remote) {
      continue;
    }
    if (!remote && !fs.DirectoryExists(location)) {
      SDB_WARN(
        STARTUP, "the tablespace location '", location,
        "' does not exist, and no table or index can be placed in it "
        "until it does: mount it, or create it with an empty directory '",
        kStoreDir, "' in it");
      continue;
    }
    if (const auto kind = layout.KindOf(location); !kind.empty()) {
      SDB_FATAL(STARTUP, "the tablespace location '", location, "' is also ",
                kind,
                " of this server: give --wal_directory and --temp_directory "
                "directories of their own");
    }
    try {
      ClaimLocation(location);
    } catch (const std::exception& e) {
      SDB_FATAL(STARTUP, duckdb::ErrorData{e}.RawMessage());
    }
    if (!remote && !fs.DirectoryExists(StoreDirOf(location))) {
      SDB_WARN(STARTUP, "the tablespace location '", location,
               "' has no directory '", kStoreDir,
               "', and no table or index can be placed in it until it does: "
               "mount the location if it is a mount point, or create '",
               StoreDirOf(location), "' if the location was recreated empty");
    }
  }
  const bool dropped = AddDroppedStores(locations, directories);
  const bool sweep = !clean || !Pins::Get().Empty() || dropped;
  std::vector<StoreListing> listings;
  if (sweep) {
    listings = ListStores(std::move(directories));
  }
  const bool recovered = search::RecoverSearchStorages(context, attached);
  const bool removed = !sweep || RemoveOrphans(listings, stores);
  ReleaseDroppedLocations();
  EndStorageWork(removed && recovered);
  std::vector<std::reference_wrapper<ForeignServerCatalogEntry>> servers;
  for (const auto& db : attached) {
    db->GetCatalog()
      .Cast<SereneDBCatalog>()
      .Set(duckdb::CatalogType::FOREIGN_SERVER_ENTRY)
      .ScanCommitted([&](duckdb::CatalogEntry& entry) {
        servers.emplace_back(entry.Cast<ForeignServerCatalogEntry>());
      });
  }
  context.security.Refresh(context);
  for (auto& server : servers) {
    try {
      context.RunFunctionInTransaction([&] { server.get().Attach(context); });
    } catch (const std::exception& e) {
      SDB_WARN(GENERAL, "failed to re-attach foreign server '",
               server.get().name.GetIdentifierName(),
               "': ", duckdb::ErrorData{e}.RawMessage());
    }
  }
}

void CloseLog() {
  auto& transactions = Transactions::Get();
  if (auto* log = transactions.GetLog(); log && StorageTidy()) {
    log->Append(ShutdownRecord());
  }
  transactions.Close();
}

void ReleaseServerOwner(const ServerDirectory& layout) {
  if (layout.Remote()) {
    auto& fs = StorageFileSystem();
    fs.TryRemoveFile(fs.JoinPath(layout.directory, kOwnerFile));
  }
}

}  // namespace sdb::catalog
