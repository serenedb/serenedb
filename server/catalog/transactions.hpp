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
#include <absl/status/status.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <iresearch/index/file_names.hpp>
#include <iresearch/main/client_context.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "catalog/directory.hpp"
#include "catalog/log.hpp"
#include "catalog/login.hpp"
#include "catalog/oid.hpp"
#include "catalog/version.hpp"
#include "catalog/walk.hpp"
#include "search/version_chain.hpp"
#include "utils/drain_gate.hpp"

namespace sdb::catalog {

inline constexpr Tick kNoSnapshot = std::numeric_limits<Tick>::max();

[[noreturn]] void FailAfterPlace(Tick commit) noexcept;

template<typename Apply>
void PastPlace(Tick commit, Apply&& apply) noexcept {
  try {
    std::forward<Apply>(apply)();
  } catch (...) {
    FailAfterPlace(commit);
  }
}

struct SessionObjects {
  SessionObjects();
  ~SessionObjects();

  Oid TakeOids() ABSL_LOCKS_EXCLUDED(commit_mutex);

  search::VersionChain<CatalogVersion> chain;
  absl::Mutex commit_mutex;
  std::vector<Oid> oid_blocks ABSL_GUARDED_BY(commit_mutex);
};

struct alignas(64) SessionSlot {
  std::atomic<Tick> snapshot{kNoSnapshot};
  std::atomic<Tick> held{kNoSnapshot};
  WalkCounters walks;
  std::atomic<Oid> login{0};
  std::atomic<Oid> place{0};
  std::atomic<Oid> place_before{0};
  std::atomic<Oid> place_next{0};
  std::atomic<bool> left{false};
  bool client = false;
  int32_t process = 0;
  uint64_t session = 0;
  std::weak_ptr<duckdb::ClientContext> context;
  std::shared_ptr<SessionObjects> objects;
  SessionSlot* next = nullptr;
};

struct SessionInfo {
  uint64_t number = 0;
  Oid login = 0;
  Oid place = 0;
  std::weak_ptr<duckdb::ClientContext> context;
  std::shared_ptr<SessionObjects> objects;
};

class Transactions final {
 public:
  static Transactions& Get();

  Tick LastCommit() const noexcept {
    return _last_commit.load(std::memory_order_acquire);
  }
  Tick LastPlaced() const ABSL_LOCKS_EXCLUDED(_sequence_mutex);
  Tick NextId() noexcept {
    return _next_id.fetch_add(1, std::memory_order_relaxed);
  }
  uint64_t NextQuery() noexcept {
    return _queries.fetch_add(1, std::memory_order_relaxed);
  }

  Tick CatalogCommit() const noexcept {
    return _catalog_commit.load(std::memory_order_acquire);
  }
  VersionPtr Published() const;
  VersionPtr Installed(Tick held, WalkCounters& walks) const {
    return _catalog->Latest(held, walks);
  }
  const search::Version<CatalogVersion>& CatalogAt(Tick snapshot,
                                                   WalkCounters& walks) const {
    return _catalog->At(snapshot, walks);
  }

  Oid NextOid();
  uint64_t PeekOid() const noexcept {
    return _next_oid.load(std::memory_order_relaxed);
  }
  void LogOids();
  Oid TakeSessionOids() ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void ReturnSessionOids(std::span<const Oid> blocks) noexcept
    ABSL_LOCKS_EXCLUDED(_walk_mutex);

  void Open(ServerDirectory directory, std::unique_ptr<Log> log,
            VersionPtr version, uint64_t next_oid)
    ABSL_LOCKS_EXCLUDED(_sequence_mutex);
  void CloseCatalog();
  void Close() ABSL_LOCKS_EXCLUDED(_sequence_mutex);
  Log* GetLog() const noexcept { return _log.get(); }
  const ServerDirectory& Directory() const noexcept { return _directory; }

  struct Placed {
    Tick commit = 0;
    Log::Position end;
    Log::Range range;
  };

  absl::Mutex& ObjectsMutex() noexcept ABSL_LOCK_RETURNED(_objects_mutex) {
    return _objects_mutex;
  }
  absl::Mutex& SequenceMutex() noexcept ABSL_LOCK_RETURNED(_sequence_mutex) {
    return _sequence_mutex;
  }
  Placed Place(const std::optional<RecordBuffer>& record)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_sequence_mutex);
  void Install(VersionPtr version, Tick commit)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_objects_mutex);
  void Write(const Placed& placed, std::optional<RecordBuffer>& record);
  void Publish(Tick commit, bool catalog, bool wait);
  void AwaitPublished(Tick commit) const;
  std::optional<Log::Position> CommitEnd(Tick commit)
    ABSL_LOCKS_EXCLUDED(_sequence_mutex);

  static constexpr uint64_t kDefaultMaxLogBytes = 1'000'000'000;

  void SetMaxLogBytes(uint64_t bytes) noexcept {
    _max_log_bytes.store(bytes, std::memory_order_relaxed);
  }

  using Pinned = absl::FunctionRef<void(std::span<const uint64_t> segments)>;

  absl::Status TruncateLog(duckdb::ClientContext* context = nullptr);
  absl::Status TruncateLog(const utils::DrainGate::Closed& checkpoints,
                           Pinned pinned);
  void MaintainLog(const Log::Position& end);
  bool SettleLog();
  bool MaintainInBackground(bool snapshot);
  [[nodiscard]] utils::DrainGate::Closed CloseCheckpoints(
    duckdb::ClientContext& context) {
    return _checkpoints.Close(context);
  }

  struct Checkpoint {
    Log::Position covered;
    uint64_t oids = 0;
    irs::FileKinds files;
    std::vector<uint64_t> file_ids;
    std::vector<RecordBuffer> records;
    bool unchanged = false;
  };

  void LogCounters();
  std::optional<Checkpoint> CaptureFinalCheckpoint();
  bool WriteFinalCheckpoint(Checkpoint final);

  SessionSlot& Join();
  SessionSlot& JoinSession(const Login& login);
  void Leave(SessionSlot& slot) noexcept ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void SetContext(SessionSlot& slot, duckdb::ClientContext& context)
    ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void SetObjects(SessionSlot& slot, std::shared_ptr<SessionObjects> objects)
    ABSL_LOCKS_EXCLUDED(_walk_mutex);
  std::vector<SessionInfo> Sessions() ABSL_LOCKS_EXCLUDED(_walk_mutex);
  uint64_t SessionCount() const noexcept {
    return _open_sessions.load(std::memory_order_relaxed);
  }

  bool IsMarked(Oid place) ABSL_LOCKS_EXCLUDED(_walk_mutex);
  bool Mark(Oid place, Tick transaction) ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void Unmark(Tick transaction) noexcept ABSL_LOCKS_EXCLUDED(_walk_mutex);
  std::vector<int32_t> AwaitPlace(duckdb::ClientContext& context, Oid place,
                                  absl::Duration timeout)
    ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void PlaceLeft() noexcept;

  Tick Acquire(std::atomic<Tick>& slot) noexcept;
  void Ended(Tick snapshot) noexcept;

  Tick Oldest() const noexcept {
    return _oldest.load(std::memory_order_acquire);
  }
  Tick RefreshOldest() ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void GarbageQueued(Tick commit) noexcept {
    _garbage_commit.fetch_max(commit, std::memory_order_relaxed);
  }
  void CollectGarbage();
  void RequestCollect() noexcept;

  struct Running {
    Tick published = 0;
    std::vector<Tick> snapshots;
    std::vector<search::StoreSnapshots> stores;
  };
  Running RunningSnapshots() ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void ReleaseVersions(Oid store, const SessionSlot& slot,
                       std::span<const Tick> snapshots)
    ABSL_LOCKS_EXCLUDED(_walk_mutex);
  void KeepVersions(const SessionSlot& slot) ABSL_LOCKS_EXCLUDED(_walk_mutex);

  uint64_t Epoch() const noexcept {
    return _epoch.load(std::memory_order_seq_cst);
  }
  uint64_t SafeEpoch() const noexcept {
    return _safe_epoch.load(std::memory_order_acquire);
  }
  WalkCounters& SharedWalks() const noexcept { return _shared_walks; }
  bool AdvanceEpoch() ABSL_LOCKS_EXCLUDED(_walk_mutex);

 private:
  enum class CollectState : uint8_t {
    Idle,
    Running,
    Again,
  };
  struct Released {
    Oid store = 0;
    const SessionSlot* slot = nullptr;
    Tick snapshot = 0;
  };
  struct PlaceMark {
    Oid place = 0;
    Tick transaction = 0;
  };

  static constexpr uint64_t kPublishRing = uint64_t{1} << 16;
  static constexpr uint64_t kOidsAhead = 1'024;
  static constexpr int64_t kMinDeadSlots = 64;

  Transactions();
  ~Transactions();

  SessionSlot& Link(std::unique_ptr<SessionSlot> slot) noexcept;
  absl::Status Truncate(duckdb::ClientContext* context, const Pinned* pinned,
                        Removals* later);
  uint64_t PastAttempt(const Log::Position& end) const noexcept;
  void RunCollector() noexcept;
  void AfterCommit() noexcept;
  std::vector<std::shared_ptr<SessionObjects>> OwnedObjects()
    ABSL_LOCKS_EXCLUDED(_walk_mutex);
  template<typename Fn>
  void WalkSlots(Fn&& fn) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_walk_mutex);
  bool Drained(uint64_t parity) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_walk_mutex);

  std::atomic<uint64_t> _epoch{2};
  std::atomic<uint64_t> _safe_epoch{0};
  mutable WalkCounters _shared_walks;
  std::atomic<SessionSlot*> _slots{nullptr};
  std::atomic<int64_t> _live_slots{0};
  std::atomic<int64_t> _dead_slots{0};
  std::atomic<uint64_t> _last_session{0};
  std::atomic<uint64_t> _open_sessions{0};
  absl::Mutex _walk_mutex;
  std::vector<Released> _released ABSL_GUARDED_BY(_walk_mutex);
  std::vector<PlaceMark> _marks ABSL_GUARDED_BY(_walk_mutex);
  std::vector<Oid> _session_blocks ABSL_GUARDED_BY(_walk_mutex);
  uint32_t _next_session_block ABSL_GUARDED_BY(_walk_mutex) = 0;
  std::atomic<bool> _marked{false};
  std::atomic<Tick> _oldest{0};
  std::atomic<Tick> _garbage_commit{0};
  std::atomic<Tick> _collected_commit{0};
  std::atomic<Tick> _awaits_below{0};
  std::atomic<CollectState> _collect_state{CollectState::Idle};
  absl::Mutex _objects_mutex;
  mutable absl::Mutex _sequence_mutex;
  Tick _reserved_commit ABSL_GUARDED_BY(_sequence_mutex) = 0;
  std::array<Log::Position, kPublishRing> _commit_end
    ABSL_GUARDED_BY(_sequence_mutex);
  Tick _opened_commit ABSL_GUARDED_BY(_sequence_mutex) = 0;
  Log::Position _opened_end ABSL_GUARDED_BY(_sequence_mutex);
  std::array<std::atomic<uint64_t>, kPublishRing> _ready{};
  std::atomic<Tick> _last_commit{0};
  std::atomic<Tick> _next_id{1};
  std::atomic<uint64_t> _queries{1};
  std::atomic<uint64_t> _next_oid{kFirstStoredOid};
  std::atomic<uint64_t> _logged_oid{0};
  std::atomic<Tick> _catalog_commit{0};
  std::optional<search::VersionChain<CatalogVersion>> _catalog;
  ServerDirectory _directory;
  std::unique_ptr<Log> _log;
  std::atomic<uint64_t> _max_log_bytes{kDefaultMaxLogBytes};
  std::atomic<uint64_t> _refused_size{0};
  std::atomic<bool> _truncating{false};
  bool _maintenance_failed = false;
  std::atomic<bool> _preparing_next{false};
  absl::Mutex _truncate_mutex;
  utils::DrainGate _checkpoints;
};

class CommittedView final {
 public:
  CommittedView();
  ~CommittedView();
  CommittedView(const CommittedView&) = delete;
  CommittedView& operator=(const CommittedView&) = delete;

  Tick Snapshot() const noexcept { return _snapshot; }
  WalkCounters& Walks() const noexcept { return _slot.walks; }
  const CatalogVersion& Catalog() const noexcept { return *_catalog; }

 private:
  SessionSlot& _slot;
  const Tick _snapshot;
  const VersionPtr _catalog;
};

size_t VersionBytes(const CatalogVersion& version) noexcept;

}  // namespace sdb::catalog
