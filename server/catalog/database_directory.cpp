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

#include "catalog/database_directory.h"

#include <absl/algorithm/container.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>
#include <vector>

#include "backup/pg_control.h"
#include "runtime/runtime.h"
#include "server/utils/lifecycle.h"
#include "server/utils/unique_id.h"

namespace sdb::catalog {
namespace {

using Removal = absl::AnyInvocable<bool()>;

struct StorageWork {
  std::atomic<uint64_t> open{0};
  std::atomic_bool untidy{false};
};

StorageWork& Work() {
  static StorageWork gWork;
  return gWork;
}

struct Ownership {
  absl::Mutex mutex;
  std::string registry ABSL_GUARDED_BY(mutex);
  irs::containers::FlatHashSet<std::string> claimed ABSL_GUARDED_BY(mutex);
  irs::containers::FlatHashSet<std::string> released ABSL_GUARDED_BY(mutex);
  irs::containers::FlatHashMap<std::string, FileLock> locked
    ABSL_GUARDED_BY(mutex);

  void WriteClaimed(std::string_view adding = {})
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    if (registry.empty()) {
      return;
    }
    std::string content;
    if (!adding.empty()) {
      absl::StrAppend(&content, adding, std::string_view{"\0", 1});
    }
    for (const auto& location : claimed) {
      absl::StrAppend(&content, location, std::string_view{"\0", 1});
    }
    irs::WriteWhole(StorageFileSystem(), registry, content, true);
  }
};

Ownership& Owners() {
  static Ownership gOwners;
  return gOwners;
}

std::string Owner() {
  return backup::PositionSource::Instance().ServerId().Bytes();
}

std::string OwnerName(std::string_view content) {
  const auto id = UniqueId::FromBytes(content);
  return id ? absl::StrCat("the server ", id->Hex()) : "an unreadable owner";
}

FileLock TakeOwnerLock(const std::string& path, std::string_view what) {
  auto locked = FileLock::Take(path, FileLock::Mode::Exclusive);
  if (!locked.ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG(what, " is in use by another running server"),
                    ERR_DETAIL(locked.status().message()));
  }
  return std::move(*locked);
}

std::string_view LocationOf(std::string_view store) {
  absl::ConsumeSuffix(&store, kStoreDir);
  absl::ConsumeSuffix(&store, "/");
  return store;
}

void ReleaseIfEmpty(std::string_view location) noexcept {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  const auto it = owners.released.find(location);
  if (it == owners.released.end()) {
    return;
  }
  try {
    auto& fs = StorageFileSystem();
    if (HoldsFiles(fs, StoreDirOf(location))) {
      return;
    }
    const auto owner = fs.JoinPath(*it, kOwnerFile);
    owners.locked.erase(*it);
    if (fs.FileExists(owner) &&
        irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, owner) ==
          Owner()) {
      fs.RemoveFile(owner);
    }
    if (owners.claimed.erase(*it) != 0) {
      owners.WriteClaimed();
    }
    owners.released.erase(it);
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "could not release tablespace location '", location,
             "': ", duckdb::ErrorData{e}.RawMessage());
  }
}

void RunRemoval(Removal&& removal) {
  auto& runtime = Runtime::Get();
  if (lifecycle::IsStopping() || runtime.IsStopping()) {
    EndStorageWork(removal());
    return;
  }
  runtime
    .Run(
      [removal = std::move(removal)]() mutable { EndStorageWork(removal()); })
    .Detach();
}

}  // namespace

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

void CreateDirectory(const std::string& path) {
  if (!StorageFileSystem().CreateDirectoryExtended(
        path, {.mode = duckdb::CreateDirectoryMode::RECURSIVE, .sync = true})) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("could not create directory \"", path, "\": it already exists"));
  }
}

void RemoveTreeOrThrow(const std::string& path) {
  duckdb::TaskScheduler::BlockingScope blocking;
  auto& fs = StorageFileSystem();
  fs.RemoveDirectoryExtended(
    path, {.mode = duckdb::RemoveDirectoryMode::RECURSIVE, .strict = true});
  if (fs.DirectoryExists(path)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("could not remove directory \"", path, "\": it is still there"));
  }
}

bool RemoveTree(const std::string& path) noexcept {
  try {
    RemoveTreeOrThrow(path);
    return true;
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "could not remove '", path,
             "': ", duckdb::ErrorData{e}.RawMessage());
    return false;
  }
}

duckdb::FileSystem& StorageFileSystem() {
  return irs::DuckDBEngine::Instance().instance().GetInternalFileSystem();
}

uint64_t StorageBytes(const std::string& directory) {
  uint64_t size = 0;
  StorageFileSystem().ListFiles(
    directory,
    [&](duckdb::OpenFileInfo& info) {
      duckdb::idx_t bytes = 0;
      if (info.extended_info &&
          info.extended_info->TryGetOption("file_size", bytes)) {
        size += bytes;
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

const std::shared_ptr<std::atomic_uint64_t>& SegmentIds() {
  static const auto gIds = std::make_shared<std::atomic_uint64_t>(0);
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

void RemoveStorage(std::string store, absl::AnyInvocable<bool()> remove_files) {
  RunRemoval([store = std::move(store),
              remove_files = std::move(remove_files)]() mutable {
    const bool tidy = remove_files();
    ReleaseIfEmpty(LocationOf(store));
    return tidy;
  });
}

void ClaimLocation(const std::string& location) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  owners.released.erase(location);
  auto& fs = StorageFileSystem();
  const auto owner = fs.JoinPath(location, kOwnerFile);
  const auto self = Owner();
  const bool owned = fs.FileExists(owner);
  if (owned) {
    if (const auto named =
          irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, owner);
        named != self) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_IN_USE),
        ERR_MSG("tablespace location \"", location,
                "\" belongs to another server"),
        ERR_DETAIL("Its ", kOwnerFile, " file names ", OwnerName(named), "."),
        ERR_HINT(
          "Use another location, or remove this one once no server uses it."));
    }
  }
  if (!owners.claimed.contains(location)) {
    owners.WriteClaimed(location);
    owners.claimed.insert(location);
  }
  if (!owned) {
    irs::WriteWhole(fs, owner, self, true);
  }
  if (duckdb::Path::IsRemote(location) || owners.locked.contains(location)) {
    return;
  }
  owners.locked.emplace(
    location, TakeOwnerLock(
                owner, absl::StrCat("tablespace location \"", location, "\"")));
}

LockedOwner LockOwner(const std::string& directory) {
  auto& fs = StorageFileSystem();
  auto path = fs.JoinPath(directory, kOwnerFile);
  fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                      duckdb::FileFlags::FILE_FLAGS_FILE_CREATE)
    ->Close();
  fs.SyncDirectory(directory);
  auto lock =
    TakeOwnerLock(path, absl::StrCat("directory \"", directory, "\""));
  auto content = irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, path);
  return {
    .path = std::move(path),
    .lock = std::move(lock),
    .content = std::move(content),
  };
}

void WriteOwner(LockedOwner& owner, std::string content) {
  const auto file = StorageFileSystem().OpenFile(
    owner.path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                  duckdb::FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  file->Write(duckdb::QueryContext{}, content.data(), content.size(), 0);
  file->Sync();
  owner.content = std::move(content);
}

void OpenLocations(std::string registry) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  auto& fs = StorageFileSystem();
  owners.claimed.clear();
  if (fs.FileExists(registry)) {
    const auto content =
      irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, registry);
    for (const auto location :
         absl::StrSplit(content, '\0', absl::SkipEmpty())) {
      owners.claimed.emplace(location);
    }
  }
  owners.registry = std::move(registry);
}

std::vector<std::string> DroppedLocations(std::span<const std::string> live) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  auto& fs = StorageFileSystem();
  const auto self = Owner();
  std::vector<std::string> dropped;
  const auto forgotten =
    absl::erase_if(owners.claimed, [&](const std::string& location) {
      if (absl::c_linear_search(live, location)) {
        return false;
      }
      try {
        const auto owner = fs.JoinPath(location, kOwnerFile);
        if (!fs.FileExists(owner) ||
            irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, owner) !=
              self) {
          return true;
        }
      } catch (const std::exception& e) {
        SDB_WARN(
          STARTUP, "could not read the owner of the location '", location,
          "' of a dropped tablespace: ", duckdb::ErrorData{e}.RawMessage());
        return false;
      }
      dropped.push_back(location);
      return false;
    });
  if (forgotten != 0) {
    owners.WriteClaimed();
  }
  return dropped;
}

void ReleaseLocation(std::string location) {
  {
    auto& owners = Owners();
    absl::MutexLock lock{&owners.mutex};
    owners.released.insert(location);
  }
  BeginStorageWork();
  RunRemoval([location = std::move(location)] {
    SDB_PARK_ONCE_ON_FAILURE("pause_location_release");
    ReleaseIfEmpty(location);
    return true;
  });
}

}  // namespace sdb::catalog
