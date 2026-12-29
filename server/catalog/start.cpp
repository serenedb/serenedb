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

#include "server/catalog/start.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/log/record.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/running.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transactions.hpp"
#include "server/network/auth/credentials.hpp"
#include "server/session/connection.hpp"
#include "server/storage/backup/pg_control.hpp"
#include "server/storage/backup/pins.hpp"
#include "server/storage/backup/restore.hpp"
#include "server/storage/log/wal_recovery.hpp"
#include "server/storage/maintenance/loop.hpp"
#include "server/storage/store.hpp"
#include "server/storage/store_commit.hpp"

namespace sdb::catalog {
namespace {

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
  auto bytes = wal_id.Bytes();
  try {
    if (replace) {
      irs::WriteWhole(fs, path, bytes, true);
    } else {
      irs::CreateWhole(fs, path, [&](duckdb::FileHandle& file) {
        file.Write(duckdb::QueryContext{}, bytes.data(), bytes.size(), 0);
      });
    }
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, "could not take the server directory '",
              layout.directory, "' for the WAL directory ", wal_id.Hex(), ": ",
              duckdb::ErrorData{e}.RawMessage());
  }
}

struct WalOwner {
  UniqueId server;
  UniqueId wal;

  bool operator==(const WalOwner&) const = default;
};

std::optional<WalOwner> ReadWalOwner(const LockedOwner& owner) {
  const std::string_view content{owner.content};
  if (content.empty()) {
    return std::nullopt;
  }
  const auto server = UniqueId::FromBytes(content.substr(0, UniqueId::kBytes));
  if (server && (content.size() == UniqueId::kBytes ||
                 content.size() == kLocationOwnerBytes)) {
    SDB_FATAL(STARTUP, "'", owner.path,
              "' names a server and no WAL directory, as the ", kOwnerFile,
              " of a tablespace location or a temporary directory does: "
              "give --wal_directory a directory of its own");
  }
  const auto wal = content.size() == 2 * UniqueId::kBytes
                     ? UniqueId::FromBytes(content.substr(UniqueId::kBytes))
                     : std::nullopt;
  if (!server || !wal) {
    SDB_FATAL(STARTUP, "'", owner.path, "' is damaged");
  }
  return WalOwner{.server = *server, .wal = *wal};
}

[[noreturn]] void RefuseWal(const WalOwner& owner,
                            const ServerDirectory& layout,
                            std::string_view held) {
  SDB_FATAL(STARTUP, "the WAL directory '", layout.wal,
            "' belongs to the server ", owner.server.Hex(), ", and '",
            layout.directory, "' holds ", held);
}

void ClaimTemp(LockedOwner& owner, const ServerDirectory& layout,
               const UniqueId& server_id) {
  if (owner.content.size() == kLocationOwnerBytes) {
    SDB_FATAL(STARTUP, "the tablespace location '", layout.temp,
              "' is also the temporary directory of this server: give "
              "--wal_directory and --temp_directory directories of their own");
  }
  const auto self = server_id.Bytes();
  const bool own = owner.content == self;
  if (!own && !owner.content.empty()) {
    SDB_INFO(STARTUP,
             "removing what another server left in the temporary "
             "directory '",
             layout.temp, "'");
  }
  duckdb::TemporaryDirectoryHandle::RemoveLeftovers(layout.temp, own);
  if (!own) {
    WriteOwner(owner, self);
  }
}

enum class OwnerStart : uint8_t {
  Kept,
  Taken,
  Replaced,
};

struct OpenedServer {
  std::optional<backup::BackupCopy> restore;
  Log::Identity identity;
  UniqueId wal_id;
  OwnerStart owner = OwnerStart::Kept;
};

void RequireNothingPast(duckdb::FileSystem& fs, const CatalogStart& start,
                        const Log::Head& stored, std::string_view wal_id) {
  const auto& layout = start.directory;
  const auto owner_path = fs.JoinPath(layout.directory, kOwnerFile);
  if (!stored.clean) {
    SDB_FATAL(STARTUP, "the server directory '", layout.directory, "' has no ",
              kOwnerFile,
              ", and its snapshot needs the WAL directory that wrote it: "
              "write the last 16 bytes of the ",
              kOwnerFile, " file of that WAL directory to '", owner_path,
              "' and start the server with that WAL directory");
  }
  if (wal_id == start.abandon_wal) {
    SDB_WARN(STARTUP, "starting '", layout.directory,
             "' from its snapshot: the WAL directory ", wal_id,
             " is cleared, with any commits it holds past the snapshot");
    return;
  }
  bool past = false;
  try {
    past = Log::HoldsPast(fs, layout.wal, stored, &ChangesNothing);
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, "the server directory '", layout.directory, "' has no ",
              kOwnerFile, ", and its WAL directory '", layout.wal,
              "' can't be read: ", duckdb::ErrorData{e}.RawMessage(),
              "; to drop what it holds, start with --abandon_wal=", wal_id);
  }
  if (past) {
    SDB_FATAL(
      STARTUP, "the server directory '", layout.directory, "' has no ",
      kOwnerFile, ", and the WAL directory '", layout.wal,
      "' holds commits past its snapshot: when they are this "
      "server's, write the last 16 bytes of '",
      fs.JoinPath(layout.wal, kOwnerFile), "' to '", owner_path,
      "' and start again; to drop them, start with --abandon_wal=", wal_id);
  }
}

void RequireAbandoned(const CatalogStart& start, std::string_view owner) {
  const auto& directory = start.directory.directory;
  if (owner != start.abandon_wal) {
    SDB_FATAL(STARTUP, "the server directory '", directory,
              "' belongs to the WAL directory ", owner,
              ", which may hold commits its snapshot does not have: "
              "start the server with that WAL directory, or, when it is "
              "lost, start with --abandon_wal=",
              owner, " and lose those commits");
  }
  SDB_WARN(STARTUP, "starting '", directory,
           "' from its snapshot without the WAL directory ", owner,
           ": the commits only that WAL holds are lost");
}

std::string FirstPassword() {
  const char* password = std::getenv("POSTGRES_PASSWORD");
  if (!password || !*password) {
    return {};
  }
  if (network::IsScramVerifier(password) || network::IsMd5Verifier(password)) {
    return password;
  }
  auto verifier = network::BuildScramVerifierString(password);
  if (!verifier) {
    SDB_FATAL(STARTUP, "could not hash the password of POSTGRES_PASSWORD");
  }
  SDB_INFO(STARTUP, "initial password set for role '",
           irs::StaticStrings::kDefaultUser, "' from POSTGRES_PASSWORD");
  return *std::move(verifier);
}

void MakeFirstObjects(LogContents& contents, bool default_database) {
  contents.oids = kFirstStoredOid;
  const auto add = [&](std::shared_ptr<Object> object) {
    const auto oid = object->header.oid;
    contents.objects.emplace(oid, std::move(object));
  };
  auto role = std::make_shared<RoleDefinition>();
  role->options = RoleOption::Superuser | RoleOption::Inherit |
                  RoleOption::CreateRole | RoleOption::CreateDb |
                  RoleOption::Login | RoleOption::Replication |
                  RoleOption::BypassRls;
  role->password = FirstPassword();
  add(std::make_shared<Object>(
    Header{.oid = kBootstrapRole,
           .kind = Kind::Role,
           .name = std::string{irs::StaticStrings::kDefaultUser}},
    std::move(role)));
  if (!default_database) {
    return;
  }
  Header database{
    .oid = static_cast<Oid>(contents.oids++),
    .owner = kBootstrapRole,
    .kind = Kind::Database,
    .name = std::string{irs::StaticStrings::kDefaultDatabase},
  };
  add(std::make_shared<Object>(
    *MakePublicSchema(static_cast<Oid>(contents.oids++), database)));
  add(std::make_shared<Object>(std::move(database),
                               std::make_shared<DatabaseDefinition>()));
}

Log::Identity CreateServer(duckdb::FileSystem& fs, const CatalogStart& start) {
  const auto& layout = start.directory;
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
  const Log::Identity identity{.server_id = UniqueId::New(),
                               .mock_nonce = backup::NewMockNonce()};
  LogContents contents;
  MakeFirstObjects(contents, start.default_database);
  fs.CreateDirectoryExtended(layout.StoreDir(),
                             {.mode = duckdb::CreateDirectoryMode::RECURSIVE,
                              .sync = true,
                              .owner_only = true});
  if (!layout.Remote()) {
    fs.TryRemoveFile(fs.JoinPath(layout.directory, backup::kPgControlFile));
  }
  Log::Create(fs, layout.wal, layout.SnapshotPath(), identity, contents.oids,
              CatalogRecords(*VersionOf(contents), 0, {}));
  SDB_IF_FAILURE("crash_after_first_snapshot") { SDB_IMMEDIATE_ABORT(); }
  return identity;
}

UniqueId IdOfCopy(const UniqueId& server) {
  constexpr auto kKept = sizeof(server.High());
  auto bytes = server.Bytes();
  bytes.replace(kKept, std::string::npos, UniqueId::New().Bytes(), kKept,
                std::string::npos);
  return *UniqueId::FromBytes(bytes);
}

bool MayRestoreOver(duckdb::FileSystem& fs, const CatalogStart& start,
                    const WalOwner& claimed, const UniqueId& source) {
  const auto& layout = start.directory;
  if (claimed.wal.Hex() == start.abandon_wal) {
    return true;
  }
  if (!layout.Remote() &&
      ResolvedPath(layout.wal)
        .starts_with(absl::StrCat(ResolvedPath(layout.directory), "/"))) {
    return true;
  }
  if (claimed.server == source) {
    return false;
  }
  const auto begun = Log::ReadHead(fs, layout.SnapshotPath());
  return begun && begun->identity.server_id == claimed.server;
}

OpenedServer OpenServer(duckdb::FileSystem& fs, const CatalogStart& start) {
  const auto& layout = start.directory;
  const bool remote = layout.Remote();
  OpenedServer opened{.restore = backup::FindRestore(layout)};
  const auto& restore = opened.restore;
  const auto stored =
    restore ? std::optional{Log::Head{.identity = restore->identity}}
            : Log::ReadHead(fs, layout.SnapshotPath());
  const auto claimed = ReadWalOwner(*start.wal_owner);
  if (claimed && !stored) {
    RefuseWal(*claimed, layout, "no server");
  }
  if (claimed) {
    const auto& server = stored->identity.server_id;
    if (restore ? claimed->server.High() != server.High()
                : claimed->server != server) {
      RefuseWal(
        *claimed, layout,
        absl::StrCat(restore ? "a backup of the server " : "the server ",
                     server.Hex()));
    }
    if (restore && !MayRestoreOver(fs, start, *claimed, server)) {
      const auto wal_id = claimed->wal.Hex();
      SDB_FATAL(STARTUP, "the WAL directory '", layout.wal,
                "' belongs to the server ", claimed->server.Hex(),
                ", and restoring the backup in '", layout.directory,
                "' would drop the commits it holds: give --wal_directory a "
                "directory of its own, or start with --abandon_wal=",
                wal_id, " and lose those commits");
    }
  }
  opened.wal_id = claimed && !restore ? claimed->wal : UniqueId::New();
  if (remote) {
    const auto owner = ReadServerOwner(fs, layout);
    if (!owner) {
      if (stored && !restore) {
        RequireNothingPast(fs, start, *stored, opened.wal_id.Hex());
      }
      opened.owner = OwnerStart::Taken;
    } else if (*owner != opened.wal_id) {
      if (!restore) {
        RequireAbandoned(start, owner->Hex());
      }
      opened.owner = OwnerStart::Replaced;
    }
  }
  if (restore) {
    opened.identity = {.server_id = IdOfCopy(restore->identity.server_id),
                       .mock_nonce = restore->identity.mock_nonce};
    backup::Restore(layout, *restore, opened.identity);
  } else if (stored) {
    opened.identity = stored->identity;
    if (opened.owner != OwnerStart::Kept) {
      Log::StartOver(fs, layout.wal, stored->number);
    }
  } else {
    opened.identity = CreateServer(fs, start);
  }
  const auto& server = opened.identity.server_id;
  if (claimed != WalOwner{.server = server, .wal = opened.wal_id}) {
    WriteOwner(*start.wal_owner,
               absl::StrCat(server.Bytes(), opened.wal_id.Bytes()));
  }
  if (start.temp_owner) {
    ClaimTemp(*start.temp_owner, layout, server);
  }
  backup::PositionSource::Instance().Adopt(
    remote ? std::string{} : layout.directory, server,
    opened.identity.mock_nonce);
  return opened;
}

void DisableSubscriptions(Log& log, LogContents& contents) {
  std::vector<ProgressState> disabled;
  for (const auto& [oid, object] : contents.objects) {
    if (object->header.kind != Kind::Subscription) {
      continue;
    }
    auto& value = contents.progress[oid];
    if (!value.enabled) {
      continue;
    }
    disabled.push_back(
      {.object = oid,
       .change = {.enabled = ProgressSwap<bool>{.value = false}}});
    value = Apply(value, disabled.back().change);
    SDB_WARN(REPLICATION, "subscription \"", object->header.name,
             "\" in database \"",
             contents.objects.at(object->header.parent)->header.name,
             "\" was disabled because the server was restored from a backup; "
             "check its replication slot, then ALTER SUBSCRIPTION ... ENABLE");
  }
  if (!disabled.empty()) {
    RecordWriter writer;
    writer.Progress(disabled);
    log.Append(std::move(writer).Finish());
  }
}

struct ListedFile {
  std::string name;
  uint64_t segment = 0;
};

struct StoreListing {
  std::string directory;
  std::vector<ListedFile> files;
  uint64_t top_segment = 0;
};

void ListStores(std::vector<std::string> directories,
                std::vector<StoreListing>& listings) {
  {
    irs::containers::FlatHashSet<std::string_view> known;
    known.reserve(listings.size());
    for (const auto& listing : listings) {
      known.insert(listing.directory);
    }
    std::erase_if(directories, [&](const std::string& directory) {
      return known.contains(directory);
    });
  }
  const auto first = listings.size();
  listings.resize(first + directories.size());
  const auto listed = std::span{listings}.subspan(first);
  irs::ParallelFor(irs::IoWorkers(), listed.size(), [&](size_t i) {
    auto& listing = listed[i];
    listing.directory = std::move(directories[i]);
    try {
      StorageFileSystem().ListFiles(
        listing.directory,
        [&](duckdb::OpenFileInfo& info) {
          uint64_t id = 0;
          if (!duckdb::FileSystem::IsDirectory(info) &&
              irs::ParseSegmentId(info.path, id)) {
            listing.top_segment = std::max(listing.top_segment, id);
            listing.files.emplace_back(std::move(info.path), id);
          }
        },
        nullptr, {.strict = true});
    } catch (const std::exception& e) {
      SDB_FATAL(STARTUP, "cannot list directory '", listing.directory,
                "': ", duckdb::ErrorData{e}.RawMessage());
    }
  });
  for (const auto& listing : listed) {
    irs::ReserveSegmentId(SegmentIds(), listing.top_segment);
  }
}

using StoresByPath =
  irs::containers::FlatHashMap<std::string, std::vector<const Object*>>;

StoresByPath PathsOf(const CatalogVersion& version) {
  StoresByPath stores;
  version.ForEach([&](const ObjectPtr& object) {
    if (HasStore(version, *object)) {
      stores[StorePathOf(version, *object)].push_back(object.get());
    }
  });
  return stores;
}

void RequirePresent(const StoresByPath& stores) {
  std::vector<const StoresByPath::value_type*> local;
  for (const auto& store : stores) {
    if (!duckdb::Path::IsRemote(store.first)) {
      local.push_back(&store);
    }
  }
  std::vector<uint8_t> absent(local.size());
  irs::ParallelFor(irs::IoWorkers(), local.size(), [&](size_t i) {
    absent[i] = !StorageFileSystem().DirectoryExists(local[i]->first);
  });
  for (size_t i = 0; i != local.size(); ++i) {
    if (absent[i]) {
      const auto& first = local[i]->second.front()->header;
      SDB_FATAL(STARTUP, "the directory '", local[i]->first, "' of ",
                first.name, " (oid ", first.oid, ") is missing");
    }
  }
}

bool RemoveOrphans(std::span<const StoreListing> listings,
                   const StoresByPath& stores) {
  auto& pins = Pins::Get();
  bool removed = true;
  for (const auto& listing : listings) {
    irs::containers::FlatHashSet<std::string> keep;
    if (const auto it = stores.find(listing.directory); it != stores.end()) {
      for (const auto* relation : it->second) {
        relation->RunningAs<search::Store>().CollectFiles(keep);
      }
    }
    std::vector<std::string> orphans;
    for (const auto& [file, segment] : listing.files) {
      if (keep.contains(file)) {
        continue;
      }
      const auto kind = irs::ParseFileKind(file);
      if (kind && pins.ParkHeld(listing.directory, segment, *kind) != 0) {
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

struct PlacedFiles {
  std::string directory;
  std::vector<Oid> relations;
  irs::FileKinds files;
};

using FilesByTablespace = irs::containers::FlatHashMap<Oid, PlacedFiles>;

Oid PlaceOf(const LogContents& contents, Oid relation) {
  const auto find = [&](Oid oid) -> const Object& {
    return *contents.objects.at(oid);
  };
  const auto tablespace = TablespaceOf(find, find(relation));
  return IsBuiltin(tablespace) ? Oid{0} : tablespace;
}

FilesByTablespace ReplayedFiles(const ServerDirectory& directory,
                                const LogContents& contents) {
  FilesByTablespace files;
  for (const auto& [oid, rows] : contents.rows) {
    const auto place = PlaceOf(contents, oid);
    const auto [it, added] = files.try_emplace(place);
    auto& placed = it->second;
    if (added) {
      placed.directory =
        place == 0
          ? directory.StoreDir()
          : StoreDirOf(
              contents.objects.at(place)->As<TablespaceDefinition>().location);
    }
    placed.relations.push_back(oid);
    for (const auto& [_, segment] : rows.Segments()) {
      irs::AddFileKinds(segment.logged.files, placed.files);
    }
  }
  return files;
}

FilesByTablespace MissingFiles(FilesByTablespace missing,
                               std::vector<StoreListing>& listings) {
  SDB_ASSERT(listings.empty());
  std::vector<irs::FileKinds*> named;
  std::vector<std::string> directories;
  named.reserve(missing.size());
  directories.reserve(missing.size());
  for (auto& [tablespace, placed] : missing) {
    if (duckdb::Path::IsRemote(placed.directory) ||
        StorageFileSystem().DirectoryExists(placed.directory)) {
      named.push_back(&placed.files);
      directories.push_back(placed.directory);
    } else if (tablespace != 0) {
      placed.files.clear();
    }
  }
  ListStores(std::move(directories), listings);
  for (size_t i = 0; i != listings.size(); ++i) {
    auto& files = *named[i];
    for (const auto& [file, id] : listings[i].files) {
      const auto kind = irs::ParseFileKind(file);
      const auto it = kind ? files.find(id) : files.end();
      if (it == files.end()) {
        continue;
      }
      it->second &= static_cast<uint8_t>(~*kind);
      if (it->second == 0) {
        files.erase(it);
      }
    }
  }
  return missing;
}

struct LostSegments {
  Oid relation = 0;
  uint64_t rows = 0;
  search::StoreDelta delta;
};

std::vector<LostSegments> FindLostSegments(
  const CatalogStart& start, const LogContents& contents,
  const FilesByTablespace& used, std::vector<StoreListing>& listings) {
  const auto missing = MissingFiles(used, listings);
  std::vector<LostSegments> lost;
  uint64_t rows = 0;
  for (const auto& [_, placed] : missing) {
    if (placed.files.empty()) {
      continue;
    }
    for (const auto oid : placed.relations) {
      const auto& replay = contents.rows.at(oid);
      LostSegments found{.relation = oid};
      std::string first;
      for (const auto& [id, segment] : replay.Segments()) {
        const auto& files = segment.logged.files;
        uint8_t gone = 0;
        irs::ForEachSetBit(files.kinds, [&](uint32_t bit) {
          const auto it = placed.files.find(files.ids[bit]);
          if (it != placed.files.end()) {
            gone |= it->second & static_cast<uint8_t>(1U << bit);
          }
        });
        if (gone == 0) {
          continue;
        }
        if (found.delta.drop.empty()) {
          const auto kind = irs::LowestKind(gone);
          first = irs::FileName(irs::FileName(files.Id(kind)), kind);
        }
        found.delta.drop.push_back(id);
        found.rows += segment.logged.rows - segment.deleted.Count();
      }
      if (found.delta.drop.empty()) {
        continue;
      }
      SDB_WARN(STARTUP, contents.objects.at(oid)->header.name, " (oid ", oid,
               ") misses files of ", found.delta.drop.size(), " of its ",
               replay.Segments().size(), " segments, with ", found.rows,
               " rows; the first missing file is '",
               StorageFileSystem().JoinPath(placed.directory, first), "'");
      rows += found.rows;
      lost.push_back(std::move(found));
    }
  }
  if (!lost.empty() && !start.abandon_missing_files) {
    SDB_FATAL(STARTUP, "files of ", lost.size(), " table(s) and index(es) of '",
              start.directory.directory,
              "' are missing, see the warnings above: put them back and start "
              "again. When they are lost for good, first copy the server "
              "directory and the locations of its tablespaces, since the start "
              "removes the segment files nothing uses, which may hold the same "
              "rows; then start with --abandon_missing_files and lose the ",
              rows, " rows of the segments that miss a file");
  }
  return lost;
}

void DropLostSegments(Log& log, LogContents& contents,
                      std::span<const LostSegments> lost) {
  irs::ChangedFiles files;
  for (const auto& [oid, rows, delta] : lost) {
    contents.rows.at(oid).Drop(delta.drop, delta.drop_memory, files);
    const auto& header = contents.objects.at(oid)->header;
    SDB_WARN(STARTUP, "dropped ", delta.drop.size(), " segment(s) with ", rows,
             " rows of ", header.name, " (oid ", oid, ")",
             header.kind == Kind::Index ? ": create the index again" : "");
  }
  RecordWriter writer;
  writer.Rows(lost.size(), [&](size_t i) {
    return RelationRows{.relation = lost[i].relation, .delta = &lost[i].delta};
  });
  auto record = std::move(writer).Finish();
  record.SetFileBytes(files.Bytes());
  log.Append(std::move(record));
}

void ParkUnused(const FilesByTablespace& snapshot,
                const FilesByTablespace& used) {
  std::vector<irs::ReleasedSegment> unused;
  for (const auto& [tablespace, placed] : snapshot) {
    const auto place = used.find(tablespace);
    for (const auto& [id, kinds] : placed.files) {
      auto rest = kinds;
      if (place != used.end()) {
        if (const auto in_use = place->second.files.find(id);
            in_use != place->second.files.end()) {
          rest &= static_cast<uint8_t>(~in_use->second);
        }
      }
      if (rest != 0) {
        irs::ReserveSegmentId(SegmentIds(), id);
        unused.emplace_back(id, rest);
      }
    }
    Pins::Get().ParkHeld(placed.directory, unused);
    SDB_ASSERT(unused.empty());
  }
}

void ClaimLocation(const ServerDirectory& directory, const Location& location,
                   bool clean) {
  const auto& path = location.Path();
  const bool remote = duckdb::Path::IsRemote(path);
  if (clean && remote) {
    return;
  }
  auto& fs = StorageFileSystem();
  if (!remote && !fs.DirectoryExists(path)) {
    SDB_WARN(STARTUP, "the tablespace location '", path,
             "' does not exist, and no table or index can be placed in it "
             "until it does: mount it, or create it with an empty directory '",
             kStoreDir, "' in it");
    return;
  }
  if (const auto kind = directory.KindOf(path); !kind.empty()) {
    SDB_FATAL(STARTUP, "the tablespace location '", path, "' is also ", kind,
              " of this server: give --wal_directory and --temp_directory "
              "directories of their own");
  }
  try {
    location.Claim();
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, duckdb::ErrorData{e}.RawMessage());
  }
  if (!remote && !fs.DirectoryExists(StoreDirOf(path))) {
    SDB_WARN(STARTUP, "the tablespace location '", path, "' has no directory '",
             kStoreDir,
             "', and no table or index can be placed in it until it does: "
             "mount the location if it is a mount point, or create '",
             StoreDirOf(path), "' if the location was recreated empty");
  }
}

}  // namespace

ObjectPtr MakePublicSchema(Oid oid, const Header& database) {
  const auto owner = IsSession(database.oid) ? database.owner : kDatabaseOwner;
  return std::make_shared<Object>(
    Header{
      .oid = oid,
      .parent = database.oid,
      .owner = owner,
      .kind = Kind::Schema,
      .grants_given = true,
      .name = std::string{kPublicSchema},
      .grants = {{.role = owner,
                  .grantor = owner,
                  .rights = AclMode::Usage | AclMode::Create},
                 {.role = kPublic, .grantor = owner, .rights = AclMode::Usage}},
    },
    std::make_shared<SchemaDefinition>());
}

void StartCatalog(const CatalogStart& start) {
  const auto& directory = start.directory;
  LogContents contents;
  auto& transactions = Transactions::Get();
  if (directory.InMemory()) {
    MakeFirstObjects(contents, start.default_database);
    transactions.Open(directory, nullptr, VersionOf(contents), contents.oids);
    return;
  }
  auto& fs = StorageFileSystem();
  BeginStorageWork();
  const auto opened = [&] {
    try {
      return OpenServer(fs, start);
    } catch (const std::exception& e) {
      SDB_FATAL(STARTUP, duckdb::ErrorData{e}.RawMessage());
    }
  }();

  duckdb::Connection connection;
  auto& context = *connection.context;
  auto log = std::make_unique<Log>(fs, directory.wal, directory.SnapshotPath());
  FilesByTablespace snapshot_files;
  const auto replayed = log->Replay(
    [&](std::span<uint8_t> payload, duckdb::StorageVersion version) {
      const auto file_bytes = ReadRecord(context, contents, payload, version);
      return Log::Applied{.closes = contents.stopped, .file_bytes = file_bytes};
    },
    [&] {
      snapshot_files = ReplayedFiles(directory, contents);
      irs::FileKinds named;
      for (const auto& [_, placed] : snapshot_files) {
        for (const auto& [id, kinds] : placed.files) {
          named[id] |= kinds;
        }
      }
      Pins::Get().ReplaceSnapshot(std::move(named));
    });
  contents.oids = std::max(contents.oids, replayed.oids);
  const bool stopped = contents.stopped || replayed.clean;
  const bool abandoned = opened.owner == OwnerStart::Replaced ||
                         (opened.owner == OwnerStart::Taken &&
                          opened.wal_id.Hex() == start.abandon_wal);
  const bool find_lost = abandoned || start.abandon_missing_files;
  const auto own_store = directory.StoreDir();
  const bool absent = !directory.Remote() && !fs.DirectoryExists(own_store);
  FilesByTablespace used;
  if (stopped || find_lost || absent) {
    used = ReplayedFiles(directory, contents);
  }
  std::vector<StoreListing> listings;
  std::vector<LostSegments> lost;
  if (find_lost) {
    lost = FindLostSegments(start, contents, used, listings);
  }
  const bool clean = stopped && !abandoned && lost.empty();
  log->SetIdentity(opened.identity);
  if (opened.owner != OwnerStart::Kept) {
    TakeServerOwner(fs, directory, opened.wal_id,
                    opened.owner == OwnerStart::Replaced);
  }
  if (stopped) {
    log->Append(StoppedRecord(false));
  }
  if (!lost.empty()) {
    DropLostSegments(*log, contents, lost);
  }
  if (const auto own = used.find(0);
      absent && (start.abandon_missing_files || own == used.end() ||
                 own->second.files.empty())) {
    fs.CreateDirectoryExtended(own_store,
                               {.mode = duckdb::CreateDirectoryMode::RECURSIVE,
                                .sync = true,
                                .owner_only = true});
  }
  if (opened.restore) {
    DisableSubscriptions(*log, contents);
    backup::FinishRestore(directory, *opened.restore);
  }
  try {
    Pins::Get().Load(fs, directory.BackupsDir());
  } catch (const std::exception& e) {
    SDB_FATAL(STARTUP, "cannot read the backups of '", directory.directory,
              "': ", duckdb::ErrorData{e}.RawMessage());
  }
  if (clean) {
    ParkUnused(snapshot_files, used);
  }

  const auto version = VersionOf(contents);
  transactions.Open(directory, std::move(log), version, contents.oids);
  const auto give_running = [&](bool tablespaces) {
    for (auto& [_, object] : contents.objects) {
      if ((object->header.kind == Kind::Tablespace) == tablespaces) {
        object->running = RestoreRunning(*version, *object, contents);
      }
    }
  };
  give_running(true);
  const auto paths = PathsOf(*version);
  RequirePresent(paths);
  give_running(false);
  std::vector<std::string> directories{own_store};
  for (const auto& [_, object] : contents.objects) {
    if (object->header.kind == Kind::Tablespace) {
      const auto& location = object->RunningAs<Location>();
      ClaimLocation(directory, location, clean);
      directories.push_back(StoreDirOf(location.Path()));
    }
  }
  for (auto& [tablespace, path] : contents.unreleased) {
    AwaitRelease({.tablespace = tablespace, .path = std::move(path)});
  }
  const bool dropped = AddDroppedStores(directories);
  const bool sweep = !clean || !Pins::Get().Empty() || dropped;
  if (sweep) {
    ListStores(std::move(directories), listings);
  }
  const auto stores = search::StoresOf(*version);
  bool tidy = true;
  context.RunFunctionInTransaction(
    [&] { tidy = search::RecoverSearchStorages(context, stores); });
  if (sweep) {
    tidy = RemoveOrphans(listings, paths) && tidy;
  }
  if (!ReleaseDroppedLocations()) {
    search::RequestSnapshot();
  }
  EndStorageWork(tidy);
  search::PreloadLocalSegments(stores);
}

void LogStop() {
  if (auto* log = Transactions::Get().GetLog();
      log && StorageTidy() && !Pins::Get().ParkedForUnstored()) {
    log->Append(StoppedRecord(true));
  }
}

void HandOver() {
  auto& transactions = Transactions::Get();
  const auto& directory = transactions.Directory();
  if (!directory.Remote()) {
    LogStop();
    return;
  }
  auto& fs = StorageFileSystem();
  fs.TryRemoveFile(fs.JoinPath(directory.directory, kOwnerFile));
  transactions.GetLog()->Clear();
}

void FinishRemovals() noexcept {
  std::string failure;
  try {
    RetryRemovals();
    if (!ReleaseDroppedLocations()) {
      failure = Transactions::Get().TruncateLog().message();
    }
  } catch (const std::exception& e) {
    failure = duckdb::ErrorData{e}.RawMessage();
  }
  if (!failure.empty()) {
    SDB_WARN(GENERAL, "the checkpoint of the stop failed: ", failure);
  }
}

VersionPtr ReadInstance(duckdb::ClientContext& context,
                        const ServerDirectory& directory,
                        const std::string& snapshot, const std::string& log,
                        std::string_view database,
                        const std::shared_ptr<InstanceOids>& oids) {
  auto& fs = duckdb::FileSystem::GetFileSystem(context);
  const auto give = [&](Oid type) { return oids->Give(type); };
  LogContents contents;
  contents.renumber_type = give;
  Log::Read(fs, log, snapshot,
            [&](std::span<uint8_t> payload, duckdb::StorageVersion version) {
              ReadRecord(context, contents, payload, version);
            });
  {
    const auto whole = VersionOf(contents);
    const auto place = FindDatabase(*whole, database);
    if (place == 0) {
      return nullptr;
    }
    absl::erase_if(contents.objects, [&](const auto& stored) {
      const auto& [oid, object] = stored;
      const auto kind = object->header.kind;
      const bool listed = kind == Kind::Server || kind == Kind::Secret;
      return oid != place && !listed &&
             (whole->PlaceOf(*object) != place || kind == Kind::Job ||
              kind == Kind::Subscription || kind == Kind::DefaultPrivileges);
    });
    absl::erase_if(contents.rows, [&](const auto& rows) {
      return !contents.objects.contains(rows.first);
    });
  }
  auto version = VersionOf(contents);
  const auto home = version->Find(FindDatabase(*version, database))
                      ->As<DatabaseDefinition>()
                      .tablespace;
  const auto path = directory.StoreDir();
  const auto find = [&](Oid of) -> const Object& { return *version->Find(of); };
  std::vector<std::shared_ptr<search::Store>> stores;
  for (auto& [oid, object] : contents.objects) {
    if (!HasStore(*version, *object)) {
      if (object->header.kind == Kind::Sequence ||
          object->header.kind == Kind::Dictionary) {
        object->running = RestoreRunning(*version, *object, contents);
      }
      continue;
    }
    if (const auto tablespace = TablespaceOf(find, *object);
        tablespace != home && !IsBuiltin(tablespace)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot read database \"", database, "\" of \"",
                directory.directory,
                "\": ", object->header.kind == Kind::Table ? "table" : "index",
                " \"", object->header.name, "\" is placed in a tablespace"));
    }
    if (!fs.DirectoryExists(path)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FILE),
        ERR_MSG("the directory \"", path, "\" of ", object->header.name,
                " (oid ", oid, ") is missing"));
    }
    auto store = std::make_shared<search::Store>(
      oid, path, true, search::MakeLayout(*version, *object), nullptr,
      [oids](Oid type) { return oids->Find(type); });
    if (const auto rows = contents.rows.find(oid);
        rows != contents.rows.end()) {
      store->Replay() = std::move(rows->second);
    }
    object->running = store;
    stores.push_back(std::move(store));
  }
  search::RecoverSearchStorages(context, stores);
  for (const auto& store : stores) {
    store->RequireReadable();
  }
  return version;
}

}  // namespace sdb::catalog
