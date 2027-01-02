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

#include "server/catalog/directory.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdlib>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/index/files.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/lifecycle.hpp"
#include "server/catalog/log/record.hpp"
#include "server/catalog/transactions.hpp"
#include "server/storage/backup/pg_control.hpp"

namespace sdb::catalog {
namespace {

constexpr std::string_view kWalDir = "wal";
constexpr std::string_view kTempDir = "temp";
constexpr std::string_view kSnapshotFile = "snapshot";
constexpr std::string_view kBackupsDir = "backups";

struct StorageWork {
  std::atomic<uint64_t> open{0};
  std::atomic_bool untidy{false};
};

StorageWork& Work() {
  static StorageWork gWork;
  return gWork;
}

struct UsedLocation {
  std::string path;
  FileLock lock;
  bool claimed = false;
  bool dropped = false;
};

struct Ownership {
  absl::Mutex mutex;
  irs::containers::FlatHashMap<Oid, UsedLocation> used ABSL_GUARDED_BY(mutex);
  irs::containers::FlatHashMap<Oid, std::string> released
    ABSL_GUARDED_BY(mutex);
};

Ownership& Owners() {
  static absl::NoDestructor<Ownership> gOwners;
  return *gOwners;
}

UniqueId ThisServer() { return backup::PositionSource::Instance().ServerId(); }

[[noreturn]] void ThrowUsed(std::string_view path, Oid tablespace) {
  const auto version = Transactions::Get().Published();
  const auto& user = version->Find(tablespace);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_OBJECT_IN_USE),
    ERR_MSG("tablespace location \"", path, "\" is already used by ",
            user ? absl::StrCat("tablespace \"", user->header.name, "\"")
                 : "a tablespace that is being created"));
}

void RequireFree(const Ownership& owners, Oid tablespace, std::string_view path,
                 std::string_view content)
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(owners.mutex) {
  if (content.empty()) {
    return;
  }
  const auto owner = DirectoryOwner::Parse(content);
  if (owner && owner->use != DirectoryOwner::Use::Tablespace) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("tablespace location \"", path, "\" is ", owner->What(), " of ",
              owner->server == ThisServer() ? "this server" : "another server"),
      ERR_DETAIL("Its ", kOwnerFile, " file names the server ",
                 owner->server.Hex(), "."),
      ERR_HINT("Use another location."));
  }
  if (!owner || owner->server != ThisServer()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("tablespace location \"", path, "\" belongs to another server"),
      ERR_DETAIL("Its ", kOwnerFile, " file names ",
                 owner ? absl::StrCat("the server ", owner->server.Hex())
                       : "an unreadable owner",
                 "."),
      ERR_HINT(
        "Use another location, or remove this one once no server uses it."));
  }
  if (owner->tablespace == tablespace) {
    return;
  }
  if (const auto it = owners.used.find(owner->tablespace);
      it != owners.used.end() && !it->second.dropped) {
    ThrowUsed(path, owner->tablespace);
  }
}

void ClaimLocation(Ownership& owners, Oid tablespace)
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(owners.mutex) {
  auto& used = owners.used.at(tablespace);
  const auto& path = used.path;
  auto& fs = StorageFileSystem();
  const auto file = fs.JoinPath(path, kOwnerFile);
  auto content = DirectoryOwner{.use = DirectoryOwner::Use::Tablespace,
                                .server = ThisServer(),
                                .tablespace = tablespace}
                   .ToString();
  const auto named =
    irs::TryReadWhole<std::string>(duckdb::QueryContext{}, fs, file);
  if (named) {
    RequireFree(owners, tablespace, path, *named);
  }
  if (duckdb::Path::IsRemote(path)) {
    if (!named) {
      if (fs.FileExists(fs.JoinPath(path, kSnapshotFile))) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                        ERR_MSG("tablespace location \"", path,
                                "\" is the directory of another server"),
                        ERR_DETAIL("It holds a ", kSnapshotFile, "."),
                        ERR_HINT("Use another location."));
      }
      irs::CreateWhole(fs, file, content);
    } else if (*named != content) {
      irs::WriteWhole(fs, file, content, true);
    }
    used.claimed = true;
    return;
  }
  if (used.claimed && named == content) {
    return;
  }
  auto owner = LockOwner("tablespace location", path);
  RequireFree(owners, tablespace, path, owner.content);
  if (owner.content != content) {
    WriteOwner(owner, std::move(content));
  }
  used.lock = std::move(owner.lock);
  used.claimed = true;
}

bool OwnedByDropped(const Ownership& owners, std::string_view content)
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(owners.mutex) {
  const auto owner = DirectoryOwner::Parse(content);
  return owner && owner->use == DirectoryOwner::Use::Tablespace &&
         owner->server == ThisServer() &&
         owners.released.contains(owner->tablespace);
}

bool RemoveOwner(const Ownership& owners, const std::string& path) noexcept
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(owners.mutex) {
  try {
    auto& fs = StorageFileSystem();
    const auto file = fs.JoinPath(path, kOwnerFile);
    const auto named =
      irs::TryReadWhole<std::string>(duckdb::QueryContext{}, fs, file);
    if (!named || !OwnedByDropped(owners, *named)) {
      return true;
    }
    if (HoldsFiles(fs, StoreDirOf(path))) {
      return false;
    }
    fs.RemoveFile(file);
    return true;
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "could not release tablespace location '", path,
             "': ", e.what());
    return false;
  }
}

std::string_view LocationOf(std::string_view store) {
  absl::ConsumeSuffix(&store, kStoreDir);
  absl::ConsumeSuffix(&store, "/");
  return store;
}

bool IsStopping() noexcept {
  return lifecycle::IsStopping() || irs::AsyncRuntime::Get().IsStopping();
}

void ReleaseLocation(Oid tablespace) noexcept {
  std::vector<Oid> freed;
  {
    auto& owners = Owners();
    absl::MutexLock lock{&owners.mutex};
    const auto it = owners.released.find(tablespace);
    if (it == owners.released.end()) {
      return;
    }
    const auto path = it->second;
    if (absl::c_any_of(
          owners.used,
          [&](const auto& used) { return used.second.path == path; }) ||
        !RemoveOwner(owners, path)) {
      return;
    }
    absl::erase_if(owners.released, [&](const auto& released) {
      const bool same = released.second == path;
      if (same) {
        freed.push_back(released.first);
      }
      return same;
    });
  }
  auto* log = Transactions::Get().GetLog();
  if (!log || IsStopping()) {
    return;
  }
  try {
    for (const auto oid : freed) {
      log->Append(ReleasedRecord(oid));
    }
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL,
             "could not log the release of the location of tablespace ",
             tablespace, ": ", e.what());
  }
}

}  // namespace

std::string ResolvedPath(const std::string& path) {
  const std::unique_ptr<char, decltype(&std::free)> resolved{
    ::realpath(path.c_str(), nullptr), &std::free};
  return resolved ? std::string{resolved.get()} : std::string{};
}

std::string ServerDirectory::DefaultWal(std::string_view directory) {
  return duckdb::FileSystem::JoinPath(directory, kWalDir);
}

std::string ServerDirectory::DefaultTemp(std::string_view directory) {
  return duckdb::FileSystem::JoinPath(directory, kTempDir);
}

std::string ServerDirectory::SnapshotPath() const {
  return duckdb::FileSystem::JoinPath(directory, kSnapshotFile);
}

std::string ServerDirectory::StoreDir() const { return StoreDirOf(directory); }

std::string ServerDirectory::BackupsDir() const {
  return duckdb::FileSystem::JoinPath(directory, kBackupsDir);
}

duckdb::FileSystem& StorageFileSystem() {
  return irs::Runtime::Get().InternalFiles();
}

void BeginStorageWork() noexcept {
  Work().open.fetch_add(1, std::memory_order_relaxed);
}

void EndStorageWork(bool tidy) noexcept {
  auto& work = Work();
  if (!tidy) {
    work.untidy.store(true, std::memory_order_relaxed);
  }
  [[maybe_unused]] const auto open =
    work.open.fetch_sub(1, std::memory_order_release);
  SDB_ASSERT(open != 0);
}

bool StorageTidy() noexcept {
  auto& work = Work();
  return work.open.load(std::memory_order_acquire) == 0 &&
         !work.untidy.load(std::memory_order_relaxed);
}

bool RemoveTree(const std::string& path) noexcept {
  try {
    duckdb::TaskScheduler::BlockingScope blocking;
    auto& fs = StorageFileSystem();
    fs.RemoveDirectoryExtended(
      path, {.mode = duckdb::RemoveDirectoryMode::RECURSIVE, .strict = true});
    if (!fs.DirectoryExists(path)) {
      return true;
    }
    SDB_WARN(GENERAL, "could not remove '", path, "': it is still there");
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "could not remove '", path, "': ", e.what());
  }
  return false;
}

uint64_t StorageBytes(const std::string& directory) {
  uint64_t size = 0;
  StorageFileSystem().ListFiles(
    directory,
    [&](duckdb::OpenFileInfo& info) {
      if (info.extended_info && info.extended_info->file_size.IsValid()) {
        size += info.extended_info->file_size.GetIndex();
      }
    },
    nullptr, {.recursive = true, .strict = true});
  return size;
}

std::string StoreDirOf(std::string_view tablespace_directory) {
  return duckdb::FileSystem::JoinPath(tablespace_directory, kStoreDir);
}

void RequireStoreDir(const std::string& store) {
  if (store.empty() || duckdb::Path::IsRemote(store) ||
      StorageFileSystem().DirectoryExists(store)) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_FILE),
    ERR_MSG("tablespace location \"", LocationOf(store),
            "\" is missing its directory \"", store, "\""),
    ERR_DETAIL("No table or index can be placed in it."),
    ERR_HINT("Mount the location if it is a mount point, or create the "
             "directory if the location was recreated empty."));
}

std::atomic_uint64_t& SegmentIds() noexcept {
  static constinit std::atomic_uint64_t gIds{0};
  return gIds;
}

bool HoldsFiles(duckdb::FileSystem& fs, const std::string& directory) {
  bool held = false;
  if (fs.DirectoryExists(directory)) {
    fs.ListFiles(directory,
                 [&](duckdb::OpenFileInfo& info) {
                   held =
                     held || (!duckdb::FileSystem::IsDirectory(info) &&
                              !info.path.empty() && !info.path.ends_with('/'));
                 },
                 nullptr, {.strict = true});
  }
  return held;
}

void RemoveStorage(absl::AnyInvocable<bool()> remove) {
  if (IsStopping()) {
    EndStorageWork(remove());
    return;
  }
  irs::AsyncRuntime::Get()
    .Run([remove = std::move(remove)] mutable { EndStorageWork(remove()); })
    .Detach();
}

LocationUse::LocationUse(Oid tablespace, std::string path)
  : _tablespace{tablespace} {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  owners.used.try_emplace(tablespace, UsedLocation{.path = std::move(path)});
}

LocationUse::~LocationUse() {
  auto& owners = Owners();
  {
    absl::MutexLock lock{&owners.mutex};
    const auto it = owners.used.find(_tablespace);
    auto used = std::move(it->second);
    owners.used.erase(it);
    if (!used.dropped) {
      return;
    }
    if (used.claimed) {
      owners.released.try_emplace(_tablespace, std::move(used.path));
    }
  }
  BeginStorageWork();
  RemoveStorage([tablespace = _tablespace] {
    SDB_PARK_ONCE_ON_FAILURE("pause_location_release");
    ReleaseLocation(tablespace);
    return true;
  });
}

Location::Location(Oid tablespace, std::string path)
  : _tablespace{tablespace},
    _path{std::move(path)},
    _use{std::make_shared<const LocationUse>(tablespace, _path)} {}

void Location::Create() const {
  const auto& directory = Transactions::Get().Directory();
  if (directory.InMemory()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("tablespaces need a server with a directory"),
                    ERR_DETAIL("This one keeps everything in memory."));
  }
  auto& owners = Owners();
  {
    absl::MutexLock lock{&owners.mutex};
    for (const auto& [tablespace, used] : owners.used) {
      if (tablespace != _tablespace && !used.dropped && used.path == _path) {
        ThrowUsed(_path, tablespace);
      }
    }
  }
  auto& fs = StorageFileSystem();
  fs.CreateDirectoryExtended(
    _path, {.mode = duckdb::Path::IsRemote(_path)
                      ? duckdb::CreateDirectoryMode::SINGLE
                      : duckdb::CreateDirectoryMode::RECURSIVE,
            .sync = true,
            .owner_only = true});
  Claim();
  fs.CreateDirectoryExtended(StoreDirOf(_path),
                             {.mode = duckdb::CreateDirectoryMode::SINGLE,
                              .sync = true,
                              .owner_only = true});
}

void Location::Claim() const {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  if (_use) {
    ClaimLocation(owners, _tablespace);
  }
}

std::shared_ptr<const LocationUse> Location::Use() const {
  absl::MutexLock lock{&Owners().mutex};
  if (!_use) {
    ThrowConcurrentUpdate();
  }
  return _use;
}

void Location::AwaitRelease() const {
  catalog::AwaitRelease({.tablespace = _tablespace, .path = _path});
}

void Location::Start() {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  absl::erase_if(owners.released, [&](const auto& released) {
    return released.second == _path;
  });
}

void Location::Dropped() noexcept {
  std::shared_ptr<const LocationUse> use;
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  if (!_use) {
    return;
  }
  auto& used = owners.used.at(_tablespace);
  used.dropped = true;
  used.lock = {};
  use = std::move(_use);
}

std::string NormalizeLocation(std::string_view location) {
  const auto parsed = duckdb::Path::FromString(location);
  if (parsed.IsRemote()) {
    if (parsed.GetScheme() == duckdb::MemoryFileSystem::PREFIX) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("tablespace location cannot be in memory"),
        ERR_DETAIL("Files under ", duckdb::MemoryFileSystem::PREFIX,
                   " are lost when the server stops."));
    }
    if (!parsed.HasAuthority()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("tablespace location must name a bucket or container"));
    }
  } else if (!location.starts_with('/')) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("tablespace location must be an absolute path"));
  }
  auto result = parsed.ToString();
  if (result.size() > 1 && result.back() == '/') {
    result.pop_back();
  }
  if (absl::c_linear_search(parsed.GetPathSegments(), kStoreDir)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("tablespace location \"", result,
                            "\" is inside the files of a tablespace"));
  }
  return result;
}

void AwaitRelease(UnreleasedLocation location) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  owners.released.insert_or_assign(location.tablespace,
                                   std::move(location.path));
}

std::vector<UnreleasedLocation> UnreleasedLocations() {
  std::vector<UnreleasedLocation> locations;
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  locations.reserve(owners.released.size());
  for (const auto& [tablespace, path] : owners.released) {
    locations.emplace_back(tablespace, path);
  }
  return locations;
}

bool AddDroppedStores(std::vector<std::string>& stores) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  auto& fs = StorageFileSystem();
  const auto listed = stores.size();
  absl::erase_if(owners.released, [&](const auto& released) {
    owners.mutex.AssertHeld();
    const auto& path = released.second;
    try {
      const auto named = irs::TryReadWhole<std::string>(
        duckdb::QueryContext{}, fs, fs.JoinPath(path, kOwnerFile));
      if (!named || !OwnedByDropped(owners, *named)) {
        return true;
      }
      if (auto store = StoreDirOf(path);
          !absl::c_linear_search(stores, store) &&
          (duckdb::Path::IsRemote(path) || fs.DirectoryExists(store))) {
        stores.push_back(std::move(store));
      }
    } catch (const std::exception& e) {
      SDB_WARN(STARTUP, "could not read the owner of the location '", path,
               "' of a dropped tablespace: ", e.what());
    }
    return false;
  });
  return stores.size() != listed;
}

void ReleaseDroppedLocations() {
  for (const auto& location : UnreleasedLocations()) {
    ReleaseLocation(location.tablespace);
  }
}

std::optional<DirectoryOwner> DirectoryOwner::Parse(std::string_view content) {
  const auto line = absl::StripTrailingAsciiWhitespace(content);
  const std::vector<std::string_view> parts = absl::StrSplit(line, ' ');
  const auto use =
    magic_enum::enum_cast<Use>(parts.front(), magic_enum::case_insensitive);
  const auto server =
    parts.size() > 1 ? UniqueId::FromHex(parts[1]) : std::nullopt;
  if (!use || !server) {
    return std::nullopt;
  }
  DirectoryOwner owner{.use = *use, .server = *server};
  if (parts.size() > 2) {
    if (owner.use == Use::Tablespace) {
      std::ignore = absl::SimpleAtoi(parts[2], &owner.tablespace);
    } else {
      owner.wal = UniqueId::FromHex(parts[2]).value_or(UniqueId{});
    }
  }
  return owner.ToString() == line ? std::optional{owner} : std::nullopt;
}

std::string DirectoryOwner::ToString() const {
  auto line = absl::StrCat(absl::AsciiStrToLower(magic_enum::enum_name(use)),
                           " ", server.Hex());
  if (use == Use::Tablespace) {
    absl::StrAppend(&line, " ", tablespace);
  } else if (use == Use::Wal || wal) {
    absl::StrAppend(&line, " ", wal.Hex());
  }
  return line;
}

std::string_view DirectoryOwner::What() const noexcept {
  switch (use) {
    case Use::Server:
      return "the directory";
    case Use::Wal:
      return "the WAL directory";
    case Use::Temporary:
      return "the temporary directory";
    case Use::Tablespace:
      return "a tablespace location";
  }
}

LockedOwner LockOwner(std::string_view what, const std::string& directory) {
  auto& fs = StorageFileSystem();
  auto path = fs.JoinPath(directory, kOwnerFile);
  fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                      duckdb::FileFlags::FILE_FLAGS_FILE_CREATE)
    ->Close();
  auto lock = FileLock::Take(path, FileLock::Mode::Exclusive);
  if (!lock.ok()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG(what, " \"", directory, "\" is in use by another running server"),
      ERR_DETAIL(lock.status().message()));
  }
  auto content = irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, path);
  return {
    .path = std::move(path),
    .lock = *std::move(lock),
    .content = std::move(content),
  };
}

void WriteOwner(LockedOwner& owner, std::string content) {
  auto& fs = StorageFileSystem();
  const auto file =
    fs.OpenFile(owner.path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                              duckdb::FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  file->Write(duckdb::QueryContext{}, content.data(), content.size(), 0);
  file->Sync();
  fs.SyncDirectory(fs.JoinPath(owner.path, ".."));
  owner.content = std::move(content);
}

}  // namespace sdb::catalog
