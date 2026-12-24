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

#include <absl/functional/any_invocable.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "server/utils/lockfile.h"

namespace sdb::catalog {

inline constexpr std::string_view kStoreDir = "segments";
inline constexpr std::string_view kOwnerFile = "OWNER";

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

duckdb::FileSystem& StorageFileSystem();
void CreateDirectory(const std::string& path);
void RemoveTreeOrThrow(const std::string& path);
bool RemoveTree(const std::string& path) noexcept;
void BeginStorageWork() noexcept;
void EndStorageWork(bool tidy) noexcept;
bool StorageTidy() noexcept;

uint64_t StorageBytes(const std::string& directory);

std::string StoreDirOf(std::string_view tablespace_directory);
void RequireStoreDir(const std::string& store);
const std::shared_ptr<std::atomic_uint64_t>& SegmentIds();
bool HoldsFiles(duckdb::FileSystem& fs, const std::string& directory);
void RemoveStorage(std::string store, absl::AnyInvocable<bool()> remove_files);

class Location final : public Running {
 public:
  Location(Oid tablespace, std::string path)
    : _path{std::move(path)}, _tablespace{tablespace} {}

  const std::string& Path() const noexcept { return _path; }

  void Create() const;
  void Dropped() noexcept final;

 private:
  std::string _path;
  Oid _tablespace;
};

std::string NormalizeLocation(std::string_view location);
void ClaimLocation(const std::string& location);
void ReleaseLocation(std::string location, Oid tablespace);
std::vector<std::string> UnreleasedLocations();
void AwaitRelease(std::string location, Oid tablespace);
bool AddDroppedStores(const irs::containers::FlatHashSet<std::string>& live,
                      std::vector<std::string>& stores);
void ReleaseDroppedLocations();

struct LockedOwner {
  std::string path;
  FileLock lock;
  std::string content;
};

LockedOwner LockOwner(const std::string& directory);
void WriteOwner(LockedOwner& owner, std::string content);

}  // namespace sdb::catalog
