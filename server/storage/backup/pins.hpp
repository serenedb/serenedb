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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::catalog {

inline constexpr std::string_view kSessionPinPrefix = "pg_backup-";

struct ParkedFiles {
  std::string root;
  uint64_t id = 0;
  uint8_t kinds = 0;
};

struct PendingFile {
  irs::FileSizes files;
  Tick commit = 0;
};

class Pins final {
 public:
  static Pins& Get();

  void Load(duckdb::FileSystem& fs, const std::string& backups);
  bool Reserve(std::string name);
  void Add(std::string name, std::span<const uint64_t> segments);
  std::vector<ParkedFiles> Remove(std::string_view name);
  void AddSnapshot(const irs::FilesById& files);
  std::vector<ParkedFiles> ReplaceSnapshot(irs::FilesById files, Tick commit);
  bool ParkedForUnstored() const;
  uint8_t ParkHeld(std::string_view root, uint64_t id, uint8_t kinds);
  bool ParkHeld(std::string_view root,
                std::vector<irs::ReleasedSegment>& segments);
  void AddPending(const irs::FilesById& files, Tick commit);
  void MovePending(std::span<const irs::SegmentFiles* const> replaced,
                   std::span<const irs::SegmentFiles* const> added,
                   Tick commit);
  uint64_t KeptBytes() const noexcept {
    return _kept_bytes.load(std::memory_order_relaxed);
  }
  uint64_t PendingBytes() const noexcept {
    return _pending_bytes.load(std::memory_order_relaxed);
  }
  bool Holds(uint64_t segment) const;
  bool Contains(std::string_view name) const;
  bool Empty() const;
  std::vector<std::string> Names() const;

 private:
  const irs::FileSizes* Named(uint64_t id) const
    ABSL_SHARED_LOCKS_REQUIRED(_mutex);
  uint8_t HeldKinds(uint64_t id, const irs::FileSizes* named) const
    ABSL_SHARED_LOCKS_REQUIRED(_mutex);
  uint8_t Park(std::string_view root, uint64_t id, uint8_t kinds)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Free(ParkedFiles& parked, const irs::FileSizes* named,
            std::vector<ParkedFiles>& freed) const
    ABSL_SHARED_LOCKS_REQUIRED(_mutex);

  mutable absl::Mutex _mutex;
  irs::containers::FlatHashMap<std::string, std::vector<uint64_t>> _pins
    ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<uint64_t, uint32_t> _held
    ABSL_GUARDED_BY(_mutex);
  bool _unstored ABSL_GUARDED_BY(_mutex) = false;
  irs::FilesById _snapshot ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<uint64_t, ParkedFiles> _parked
    ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<uint64_t, PendingFile> _pending
    ABSL_GUARDED_BY(_mutex);
  std::atomic<uint64_t> _kept_bytes{0};
  std::atomic<uint64_t> _pending_bytes{0};
};

void RemoveParked(std::span<const ParkedFiles> parked,
                  Removals* later = nullptr);

}  // namespace sdb::catalog
