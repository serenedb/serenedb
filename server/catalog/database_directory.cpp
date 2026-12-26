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
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <span>
#include <utility>
#include <vector>

#include "backup/pg_control.h"
#include "server/utils/lifecycle.h"
#include "server/utils/unique_id.h"

namespace sdb::catalog {
namespace {

using Removal = absl::AnyInvocable<bool()>;

struct StorageWork {
  using Files =
    irs::containers::FlatHashMap<std::string, std::vector<std::string>>;

  std::atomic<uint64_t> open{0};
  std::atomic_bool untidy{false};
  absl::Mutex mutex;
  Files failed ABSL_GUARDED_BY(mutex);
};

StorageWork& Work() {
  static StorageWork gWork;
  return gWork;
}

struct Ownership {
  using Released = irs::containers::FlatHashMap<std::string, duckdb::idx_t>;

  absl::Mutex mutex;
  Released released ABSL_GUARDED_BY(mutex);
  irs::containers::FlatHashSet<duckdb::idx_t> releasing ABSL_GUARDED_BY(mutex);
  irs::containers::FlatHashMap<std::string, FileLock> locked
    ABSL_GUARDED_BY(mutex);

  void Forget(Released::iterator it) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    releasing.erase(it->second);
    released.erase(it);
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

bool ReleaseIfEmpty(Ownership& owners, const std::string& location) noexcept
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(owners.mutex) {
  try {
    auto& fs = StorageFileSystem();
    if (HoldsFiles(fs, StoreDirOf(location))) {
      return false;
    }
    const auto owner = fs.JoinPath(location, kOwnerFile);
    owners.locked.erase(location);
    if (irs::TryReadWhole<std::string>(duckdb::QueryContext{}, fs, owner) ==
        Owner()) {
      fs.RemoveFile(owner);
    }
    return true;
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "could not release tablespace location '", location,
             "': ", duckdb::ErrorData{e}.RawMessage());
    return false;
  }
}

void ReleaseIfEmpty(std::string_view location) noexcept {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  if (const auto it = owners.released.find(location);
      it != owners.released.end() && ReleaseIfEmpty(owners, it->first)) {
    owners.Forget(it);
  }
}

void RunRemoval(Removal&& removal) {
  auto& runtime = irs::Runtime::Get();
  if (lifecycle::IsStopping() || runtime.IsStopping()) {
    EndStorageWork(removal());
    return;
  }
  runtime
    .Run(
      [removal = std::move(removal)]() mutable { EndStorageWork(removal()); })
    .Detach();
}

bool TryRemoveFiles(const std::string& store,
                    std::span<const std::string> files) {
  auto& fs = StorageFileSystem();
  SDB_IF_FAILURE("pause_removal_midway") {
    if (!files.empty()) {
      fs.RemoveFile(fs.JoinPath(store, *absl::c_min_element(files)));
      SDB_PARK_ONCE_ON_FAILURE("pause_removal_midway");
    }
  }
  SDB_IF_FAILURE("storage_removal_fails") { return false; }
  return irs::RemoveIndexFiles(fs, store, files);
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
  if (work.open.load(std::memory_order_acquire) != 0 ||
      work.untidy.load(std::memory_order_relaxed)) {
    return false;
  }
  absl::MutexLock lock{&work.mutex};
  return work.failed.empty();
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
  return irs::Runtime::Get().Db().GetInternalFileSystem();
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

void RemoveStorage(std::string store,
                   absl::AnyInvocable<std::vector<std::string>()> files) {
  RunRemoval([store = std::move(store), files = std::move(files)]() mutable {
    auto names = files();
    if (!TryRemoveFiles(store, names)) {
      auto& work = Work();
      absl::MutexLock lock{&work.mutex};
      auto& failed = work.failed[store];
      irs::containers::ReserveMore(failed, names.size());
      absl::c_move(names, std::back_inserter(failed));
    }
    ReleaseIfEmpty(LocationOf(store));
    return true;
  });
}

void RemoveFiles(std::string store, std::vector<std::string> files) {
  BeginStorageWork();
  RemoveStorage(std::move(store), [files = std::move(files)]() mutable {
    return std::move(files);
  });
}

void RetryRemovals() {
  StorageWork::Files failed;
  {
    auto& work = Work();
    absl::MutexLock lock{&work.mutex};
    failed.swap(work.failed);
  }
  for (auto& [store, files] : failed) {
    RemoveFiles(store, std::move(files));
  }
}

void ClaimLocation(const std::string& location) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  if (const auto it = owners.released.find(location);
      it != owners.released.end()) {
    owners.Forget(it);
  }
  auto& fs = StorageFileSystem();
  const auto owner = fs.JoinPath(location, kOwnerFile);
  const auto self = Owner();
  const auto named =
    irs::TryReadWhole<std::string>(duckdb::QueryContext{}, fs, owner);
  if (!named) {
    irs::WriteWhole(fs, owner, self, true);
  } else if (*named != self) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("tablespace location \"", location,
              "\" belongs to another server"),
      ERR_DETAIL("Its ", kOwnerFile, " file names ", OwnerName(*named), "."),
      ERR_HINT(
        "Use another location, or remove this one once no server uses it."));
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

bool Releasing(duckdb::idx_t tablespace) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  return owners.releasing.contains(tablespace);
}

bool AddDroppedStores(const irs::containers::FlatHashSet<std::string>& live,
                      std::vector<std::string>& stores) {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  auto& fs = StorageFileSystem();
  const auto self = Owner();
  const auto listed = stores.size();
  for (auto it = owners.released.begin(); it != owners.released.end();) {
    const auto& location = it->first;
    try {
      const auto owner = fs.JoinPath(location, kOwnerFile);
      if (live.contains(location) ||
          irs::TryReadWhole<std::string>(duckdb::QueryContext{}, fs, owner) !=
            self) {
        owners.Forget(it++);
        continue;
      }
      if (auto store = StoreDirOf(location);
          duckdb::Path::IsRemote(location) || fs.DirectoryExists(store)) {
        stores.push_back(std::move(store));
      }
    } catch (const std::exception& e) {
      SDB_WARN(
        STARTUP, "could not read the owner of the location '", location,
        "' of a dropped tablespace: ", duckdb::ErrorData{e}.RawMessage());
    }
    ++it;
  }
  return stores.size() != listed;
}

bool ReleaseDroppedLocations() {
  auto& owners = Owners();
  absl::MutexLock lock{&owners.mutex};
  for (auto it = owners.released.begin(); it != owners.released.end();) {
    if (ReleaseIfEmpty(owners, it->first)) {
      owners.Forget(it++);
    } else {
      ++it;
    }
  }
  return owners.released.empty();
}

void ReleaseLocation(std::string location, duckdb::idx_t tablespace) {
  {
    auto& owners = Owners();
    absl::MutexLock lock{&owners.mutex};
    const auto [it, added] = owners.released.try_emplace(location, tablespace);
    if (!added) {
      owners.releasing.erase(std::exchange(it->second, tablespace));
    }
    owners.releasing.insert(tablespace);
  }
  BeginStorageWork();
  RunRemoval([location = std::move(location)] {
    SDB_PARK_ONCE_ON_FAILURE("pause_location_release");
    ReleaseIfEmpty(location);
    return true;
  });
}

}  // namespace sdb::catalog
