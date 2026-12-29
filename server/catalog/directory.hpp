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
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/files.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/unique_id.hpp"
#include "server/app/lockfile.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"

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
  std::string_view KindOf(std::string_view path) const;

  std::string directory;
  std::string wal;
  std::string temp;
};

std::string ResolvedPath(const std::string& path);
duckdb::FileSystem& StorageFileSystem();
bool RemoveTree(const std::string& path) noexcept;
void BeginStorageWork() noexcept;
void EndStorageWork(bool tidy) noexcept;
bool StorageTidy() noexcept;

uint64_t StorageBytes(const std::string& directory);

std::string StoreDirOf(std::string_view tablespace_directory);
void RequireStoreDir(const std::string& store);
std::atomic_uint64_t& SegmentIds() noexcept;
bool HoldsFiles(duckdb::FileSystem& fs, const std::string& directory);

using Removals = std::vector<absl::AnyInvocable<void()>>;

void RemoveStorage(absl::AnyInvocable<bool()> remove,
                   Removals* later = nullptr);
bool TryRemoveFiles(const std::string& store,
                    std::span<const irs::ReleasedSegment> segments);
void RemoveFiles(std::string store, std::vector<irs::ReleasedSegment> segments,
                 Removals* later = nullptr);
void RetryRemovals(Removals* later = nullptr);

class LocationUse final {
 public:
  LocationUse(Oid tablespace, std::string path);
  ~LocationUse();
  LocationUse(const LocationUse&) = delete;
  LocationUse& operator=(const LocationUse&) = delete;

 private:
  const Oid _tablespace;
};

class Location final : public Running {
 public:
  Location(Oid tablespace, std::string path);

  const std::string& Path() const noexcept { return _path; }

  void Create() const;
  void Claim() const;
  std::shared_ptr<const LocationUse> Use() const;
  void AwaitRelease() const;
  void Start() final;
  void Dropped() noexcept final;

 private:
  const Oid _tablespace;
  const std::string _path;
  std::shared_ptr<const LocationUse> _use;
};

struct UnreleasedLocation {
  Oid tablespace = 0;
  std::string path;
};

std::string NormalizeLocation(std::string_view location);
void AwaitRelease(UnreleasedLocation location);
std::vector<UnreleasedLocation> UnreleasedLocations();
bool AddDroppedStores(std::vector<std::string>& stores);
bool ReleaseDroppedLocations();

inline constexpr size_t kLocationOwnerBytes = UniqueId::kBytes + sizeof(Oid);

struct LockedOwner {
  std::string path;
  FileLock lock;
  std::string content;
};

LockedOwner LockOwner(std::string_view what, const std::string& directory);
void WriteOwner(LockedOwner& owner, std::string content);

}  // namespace sdb::catalog
