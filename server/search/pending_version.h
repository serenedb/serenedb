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
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "search/store_commit.h"
#include "search/store_replay.h"
#include "search/store_version.h"

namespace sdb::search {

class Store;
class PendingVersion;

struct VersionOutput {
  std::shared_ptr<const irs::Segment> segment;
  std::vector<uint64_t> inputs;
  std::vector<std::vector<irs::FieldPatch>> folded;
  std::vector<irs::DocMap> maps;
  bool pieces = false;
};

struct VersionOutputs {
  std::vector<VersionOutput> outputs;
  uint64_t boundary = 0;
};

class Lineage {
 public:
  std::vector<std::weak_ptr<PendingVersion>> Versions() const;
  std::vector<const PendingVersion*> Select(
    const irs::containers::FlatHashSet<const PendingVersion*>& versions) const;
  uint64_t FrozenMemory() const;
  void Add(const std::shared_ptr<PendingVersion>& version);
  void Committed(const PendingVersion& version) noexcept;
  void Remove(const PendingVersion& version) noexcept;

 private:
  struct Entry {
    std::weak_ptr<PendingVersion> version;
    const PendingVersion* key = nullptr;
    Tick tick = 0;
    uint64_t boundary = 0;
    bool committed = false;
  };

  mutable absl::Mutex _mutex;
  std::vector<Entry> _entries ABSL_GUARDED_BY(_mutex);
};

class PendingVersion {
 public:
  PendingVersion(std::shared_ptr<Lineage> lineage,
                 const std::shared_ptr<Store>& source,
                 std::shared_ptr<const StoreVersion> state);
  ~PendingVersion();
  PendingVersion(const PendingVersion&) = delete;
  PendingVersion& operator=(const PendingVersion&) = delete;

  Tick StateTick() const noexcept { return _tick; }
  uint64_t Boundary() const noexcept { return _boundary; }
  const std::shared_ptr<const StoreVersion>& Forked() const noexcept {
    return _forked;
  }
  std::shared_ptr<Store> Source() const noexcept { return _source.lock(); }
  bool Committed() const noexcept {
    return _committed.load(std::memory_order_acquire);
  }
  Lineage& GetLineage() const noexcept { return *_lineage; }

  [[nodiscard]] bool Join(const std::shared_ptr<Store>& copy);
  void Materialize();

 private:
  std::vector<std::shared_ptr<Store>> LiveCopies();
  std::shared_ptr<const StoreVersion> State() const;
  void Write(Store& writer, const StoreVersion& state)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_run);
  void Commit(std::span<const std::shared_ptr<Store>> copies)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_run);
  void Rebase(const VersionOutputs& outputs, Tick tick);
  bool Abandon();
  void Retire();

  absl::Mutex _run;
  mutable absl::Mutex _members ABSL_ACQUIRED_AFTER(_run);
  std::shared_ptr<Lineage> _lineage;
  std::weak_ptr<Store> _source;
  std::shared_ptr<const StoreVersion> _forked;
  Tick _tick;
  uint64_t _boundary;
  std::shared_ptr<const StoreVersion> _state ABSL_GUARDED_BY(_members);
  std::vector<uint64_t> _pinned ABSL_GUARDED_BY(_members);
  std::vector<std::weak_ptr<Store>> _copies ABSL_GUARDED_BY(_members);
  bool _abandoned ABSL_GUARDED_BY(_members) = false;
  VersionOutputs _outputs ABSL_GUARDED_BY(_run);
  bool _written ABSL_GUARDED_BY(_run) = false;
  std::atomic<bool> _committed{false};
};

bool HasInputs(const StoreVersion& state) noexcept;

std::optional<Replacement> PrepareAdoption(
  const StoreVersion& state, const VersionOutputs& version,
  absl::FunctionRef<bool(uint64_t)> available,
  absl::FunctionRef<
    std::shared_ptr<StoreEntry>(const std::shared_ptr<const irs::Segment>&)>
    entry,
  Tick oldest);

void RegisterFork(Store& source, const std::shared_ptr<Store>& copy,
                  const std::shared_ptr<const StoreVersion>& state);

void MaterializeUpTo(const std::shared_ptr<PendingVersion>& version);

struct RecoveredFork {
  std::shared_ptr<Store> copy;
  std::shared_ptr<const ReplayVersion> version;
};

void RebuildVersions(std::span<const std::shared_ptr<Store>> stores,
                     std::span<const RecoveredFork> forks,
                     const RecoveryShares& shares);

}  // namespace sdb::search
