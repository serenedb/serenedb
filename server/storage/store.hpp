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

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/index/merge/writer.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/io/buffer/releasable_memory.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/storage/engine.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/log/store_replay.hpp"
#include "server/storage/maintenance/compaction_claims.hpp"
#include "server/storage/maintenance/maintenance.hpp"
#include "server/storage/maintenance/merge_executor.hpp"
#include "server/storage/merge_registry.hpp"
#include "server/storage/store_commit.hpp"
#include "server/storage/store_stats.hpp"
#include "server/storage/version_chain.hpp"
#include "server/storage/walk_guard.hpp"

namespace sdb::search {

struct ReadView {
  const StoreVersion* version = nullptr;
  const StoreVersion* state = nullptr;
  const FileManifest* manifest = nullptr;
};

struct SegmentReplacement {
  irs::WrittenSegment written;
  irs::TrackedVector<irs::DocMap> absorbed;
};

struct LayoutClaim {
  Tick transaction = 0;
  int32_t process = 0;
};

struct StaleSegments {
  std::unique_ptr<const StoreVersion> version;
  LayoutPtr layout;
  CompactionClaims::Claim claim;
  uint64_t live = 0;
};

class Store final : public catalog::Running,
                    public std::enable_shared_from_this<Store> {
 public:
  Store(catalog::Oid id, std::string path, bool read_only, LayoutPtr layout,
        std::shared_ptr<const catalog::LocationUse> location = nullptr,
        irs::SegmentDirectory::RenumberType renumber = nullptr);
  ~Store() final;

  Store(const Store&) = delete;
  Store& operator=(const Store&) = delete;

  catalog::Oid GetId() const noexcept { return _id; }
  uint64_t Serial() const noexcept { return _serial; }
  void Renumber(absl::FunctionRef<catalog::Oid(catalog::Oid)> number);
  const std::string& Root() const noexcept { return _root; }
  bool Remote() const noexcept { return _remote; }
  bool IsDurable() const noexcept { return _on_disk && !_read_only; }

  void Start() final;
  // A drop commits while readers may still hold this store; the destructor
  // removes its segment files once the last of them lets go. Never set on
  // shutdown or detach, where the files must survive.
  void Dropped() noexcept final {
    if (!_read_only) {
      _dropped.store(true, std::memory_order_release);
    }
  }
  bool IsDropped() const noexcept {
    return _dropped.load(std::memory_order_acquire);
  }
  void Close() {
    if (IsDurable() && !IsDropped()) {
      CloseFiles();
    }
  }

  void Break(std::string error);
  bool IsBroken() const noexcept { return !_broken.empty(); }
  void RequireReadable() const;

  LayoutPtr CurrentLayout() const ABSL_LOCKS_EXCLUDED(_layout_mutex);
  const LayoutPtr& LockedLayout() const noexcept;
  void SetLayout(LayoutPtr layout) noexcept ABSL_LOCKS_EXCLUDED(_layout_mutex);
  void PublishLayout(Tick tick) ABSL_LOCKS_EXCLUDED(_state_mutex);

  LayoutClaim Claimed() const noexcept;
  void ClaimLayout(LayoutClaim claim, LayoutPtr layout) noexcept;
  void EndClaim(Tick transaction) noexcept ABSL_LOCKS_EXCLUDED(_commit_mutex);
  void ClaimInstalled(Tick transaction) noexcept;

  struct ReindexReleaser {
    void operator()(Store* store) const noexcept;
  };
  using ReindexClaim = std::unique_ptr<Store, ReindexReleaser>;
  [[nodiscard]] ReindexClaim ClaimReindex(duckdb::ClientContext& context,
                                          bool waits);

  void PruneVersions(std::span<const Tick> running, Tick published);
  bool FreeVersions();

  std::shared_ptr<const StoreVersion> State() const;
  const search::Version<StoreVersion>& VersionAt(
    Tick snapshot, catalog::WalkCounters& walks) const {
    return _versions->At(snapshot, walks);
  }
  VersionChain<StoreVersion>& Versions() noexcept { return *_versions; }

  std::unique_ptr<const StoreVersion> View(const StoreVersion& state,
                                           const OwnWrites& own) const;
  StoreRead Read(const OwnWrites& own) const;
  std::unique_ptr<const StoreVersion> ColdView() const {
    return Build(*State(), {}, Scope::Cold);
  }
  static irs::TrackedVector<irs::SegmentView> PieceView(
    std::span<const std::shared_ptr<const StoreEntry>> pieces,
    bool keep_deleted);
  uint64_t LiveDocs() const;
  uint64_t ByteSize() const;
  irs::WrittenSegment OpenSegment(const irs::SegmentEntry& segment) const;

  struct Memory {
    irs::TrackedVector<std::shared_ptr<const StoreEntry>> pieces;
    uint64_t end = 0;
  };
  Memory InMemory() const;
  irs::TrackedVector<std::shared_ptr<const StoreEntry>> MergeRun() const;
  bool HasMergeRun() const noexcept {
    return _merge_run.load(std::memory_order_relaxed);
  }

  std::shared_ptr<const irs::DocRemoval> Resolve(
    const std::shared_ptr<const irs::DocRemoval>& removal) const;
  irs::TrackedVector<SegmentPatch> Resolve(
    irs::TrackedVector<SegmentPatch>&& patches) const;
  Tick Conflict(const irs::DocRemoval& removal, Tick snapshot) const;
  Tick LastWrite() const noexcept {
    return _last_write.load(std::memory_order_acquire);
  }

  StoreDelta CommitDelta(const StoreCommit& commit, LoggedRows&& rows) const;
  [[nodiscard]] bool Apply(duckdb::ClientContext& context, Tick tick,
                           StoreCommit&& commit);

  struct Replacement {
    irs::TrackedVector<uint64_t> replaced;
    irs::TrackedVector<std::shared_ptr<StoreEntry>> added;
    irs::TrackedVector<irs::DocMap> maps;
    StoreDelta delta;
  };
  Replacement PrepareReplace(
    std::span<const uint64_t> replaced,
    std::span<const std::span<const irs::FieldPatch>> folded,
    irs::TrackedVector<std::shared_ptr<StoreEntry>>&& added,
    irs::TrackedVector<irs::DocMap>&& maps, uint64_t memory_below) const;
  std::shared_ptr<const StoreVersion> Replace(Tick tick,
                                              Replacement&& replacement);
  std::shared_ptr<StoreEntry> SegmentEntry(HeldSegment&& segment) const;
  std::shared_ptr<StoreEntry> PieceEntry(
    HeldSegment piece, uint64_t first, const Layout& layout,
    std::span<const std::shared_ptr<const StoreEntry>> merged) const;

  void Reopen(Tick tick, std::span<const uint64_t> segments)
    ABSL_LOCKS_EXCLUDED(_state_mutex);

  bool Collectable(Tick oldest) const;
  void Collect(Tick tick, Tick oldest);

  absl::Mutex& CommitMutex() const noexcept ABSL_LOCK_RETURNED(_commit_mutex) {
    return _commit_mutex;
  }

  bool Unsettled() const;

  std::shared_ptr<const StoreVersion> HeadState() const
    ABSL_LOCKS_EXCLUDED(_state_mutex);

  void Recover(StoreReplay&& replay);

  struct Piece {
    irs::SegmentSession session;
    uint64_t id = 0;
  };
  Piece StartPiece(const Layout& layout, uint64_t id) const;
  void WriteOut();
  void PiecesAdded() noexcept;
  uint64_t PieceBytes() const noexcept {
    return _piece_bytes.load(std::memory_order_relaxed);
  }
  uint64_t DirtyBytes() const noexcept {
    return _dirty_bytes.load(std::memory_order_relaxed);
  }
  bool OverBudget() const noexcept {
    return PieceBytes() + DirtyBytes() >=
           _segment_memory_max.load(std::memory_order_relaxed);
  }
  uint64_t InlineRowsMax() noexcept {
    return GetTasksSettings().compaction_floor_segment_bytes.load(
      std::memory_order_relaxed);
  }
  void SyncSegments() const;
  void RewriteDirtiest();

  irs::SegmentSession Session(const Layout& layout) const;
  irs::SegmentLimits Limits(const Layout& layout) const noexcept;
  irs::SegmentWriterOptions MergeOptions(const Layout& layout,
                                         bool to_disk) const;

  class Merge;

  [[nodiscard]] std::shared_ptr<Merge> Claim(
    MergeOrigin origin, const irs::CompactionPolicy& policy,
    irs::MergeProgress progress, const irs::Workers& workers);

  ResultWithTime CompactUnsafe(const irs::CompactionPolicy& policy,
                               const irs::MergeProgress& progress,
                               bool& empty_compaction,
                               const irs::Workers& workers,
                               const MergeWorkers& merge);
  ResultWithTime CleanupUnsafe();
  void RequestCleanup() noexcept;

  void Settle();
  bool TrySettle(const MergeContexts::Lease& lease)
    ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void Pack();
  void AwaitStorage() const;
  [[nodiscard]] absl::Status VacuumCompact(duckdb::ClientContext& context,
                                           uint32_t target_segments);

  StoreStats GetStats() const;

  TasksSettings& GetTasksSettings() noexcept { return _tasks_settings; }
  void NudgeCompaction() noexcept {
    _compaction_gen.fetch_add(1, std::memory_order_release);
    WakeMaintenance();
  }
  uint64_t CompactionGeneration() const noexcept {
    return _compaction_gen.load(std::memory_order_acquire);
  }

  std::optional<StaleSegments> ClaimStale(duckdb::ClientContext& context,
                                          uint64_t bytes_max);
  void AwaitMerges(duckdb::ClientContext& context);
  std::shared_ptr<const StoreVersion> ReplaceSegments(
    std::span<const irs::SegmentView* const> replaced, const Layout& layout,
    irs::TrackedVector<SegmentReplacement> replacements);

  StoreReplay& Replay() noexcept { return _replay; }
  void CollectFiles(irs::TrackedFlatHashSet<std::string>& files) const;
  void ScheduleRecovery(duckdb::ClientContext& context,
                        duckdb::TaskExecutor& replays);
  bool FinishReplay();
  std::shared_ptr<const StoreVersion> PreloadState() const;

  std::optional<catalog::RecordBuffer> SnapshotRecord(
    const StoreVersion& state, irs::Parallel parallel) const;

 private:
  static constexpr uint32_t kReindexing = 1;
  static constexpr uint32_t kReindexWaiter = 2;

  void ApplyOptions(const StoreOptions& options) noexcept;

  enum class Scope : uint8_t {
    All,
    Cold,
  };

  const search::Version<StoreVersion>& Head() const noexcept {
    return _versions->Head();
  }
  std::unique_ptr<const StoreVersion> Build(const StoreVersion& state,
                                            const OwnWrites& own,
                                            Scope scope) const;
  std::shared_ptr<StoreVersion> SameEntries() const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_state_mutex);
  void Publish(std::shared_ptr<StoreVersion> state, Tick tick, Tick arranged)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_state_mutex);
  void CountPieces(const StoreVersion& state) noexcept;
  StoreStats VersionStats() const;

  struct GroupCompaction {
    absl::Status status;
    bool merged = false;
    bool contended = false;
  };

  GroupCompaction CompactGroup(std::span<const uint64_t> ids,
                               const irs::MergeProgress& progress,
                               const irs::Workers& workers,
                               const MergeWorkers& merge);

  bool CloseFiles();
  absl::Status RemoveReleased();
  std::shared_ptr<const StoreVersion> CommitReplace(
    std::span<const uint64_t> replaced,
    std::span<const std::span<const irs::FieldPatch>> folded,
    irs::TrackedVector<std::shared_ptr<StoreEntry>> added,
    irs::TrackedVector<irs::DocMap> maps, uint64_t memory_below, bool logged);
  void CommitUnlogged(absl::FunctionRef<void(Tick)> apply);
  irs::WrittenSegment ReplayPiece(duckdb::ClientContext& context,
                                  const Layout& layout,
                                  std::span<const StoreReplay::Chunk> chunks);
  void MaintainPieces();
  void RunCoalesced(std::atomic<uint64_t> Store::* requests,
                    void (*work)(Store&), std::string_view what) noexcept;
  bool WriteOutLocked(const MergeContexts::Lease* lease)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_write_out_mutex);
  void MergePiecesLocked(
    std::span<const std::shared_ptr<const StoreEntry>> pieces)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_write_out_mutex);

  TasksSettings _tasks_settings;
  MaintenanceCounters _maintenance;
  std::atomic<uint64_t> _compaction_gen{0};
  bool _on_disk;
  bool _read_only;
  bool _remote;
  std::atomic<bool> _dropped{false};
  std::atomic<uint32_t> _reindex_state{0};
  uint64_t _serial;
  std::string _memory;
  std::string _root;
  std::shared_ptr<const catalog::LocationUse> _location;
  std::string _broken;
  std::shared_ptr<irs::ReleasedSegments> _released =
    std::make_shared<irs::ReleasedSegments>();
  std::atomic<uint64_t> _segment_memory_max{0};
  std::shared_ptr<const irs::SegmentDirectory> _segments;
  std::shared_ptr<const irs::SegmentDirectory> _writes;
  std::shared_ptr<const irs::SegmentDirectory> _pieces;
  CompactionClaims _claims;
  absl::Mutex _write_out_mutex;
  std::atomic<Tick> _storage_tick{0};
  std::atomic<Tick> _last_write{0};
  mutable absl::Mutex _state_mutex;
  std::optional<VersionChain<StoreVersion>> _versions;
  mutable absl::Mutex _commit_mutex;
  LayoutClaim _claimed ABSL_GUARDED_BY(_commit_mutex);
  mutable absl::Mutex _layout_mutex;
  LayoutPtr _layout ABSL_GUARDED_BY(_layout_mutex);
  std::atomic<uint64_t> _piece_bytes{0};
  std::atomic<uint64_t> _dirty_bytes{0};
  std::atomic<bool> _merge_run{false};
  catalog::Oid _id;
  std::atomic<uint64_t> _piece_requests{0};
  std::atomic<uint64_t> _cleanup_requests{0};
  std::atomic<uint32_t> _merges{0};
  StoreReplay _replay;
  struct Unwritten final : duckdb::ReleasableMemory {
    explicit Unwritten(Store& store) noexcept
      : ReleasableMemory{[](ReleasableMemory& memory) noexcept {
          static_cast<Unwritten&>(memory).store.PiecesAdded();
        }},
        store{store} {}
    Store& store;
  } _unwritten{*this};
};

class Store::Merge final {
 public:
  Merge(std::shared_ptr<Store> store, MergeOrigin origin,
        const irs::CompactionPolicy& policy, irs::MergeProgress progress,
        const irs::Workers& workers);

  Merge(const Merge&) = delete;
  Merge& operator=(const Merge&) = delete;

  bool Empty() const noexcept { return _claim.Empty(); }

  static void Submit(std::shared_ptr<Merge> merge, const MergeWorkers& workers,
                     MergeDone done);

 private:
  class Entered {
   public:
    Entered() : _entered{GetSearchEngine().EnterMerge()} {}
    ~Entered() {
      if (_entered) {
        GetSearchEngine().LeaveMerge();
      }
    }
    Entered(const Entered&) = delete;
    Entered& operator=(const Entered&) = delete;

    explicit operator bool() const noexcept { return _entered; }

   private:
    bool _entered;
  };

  class Counted {
   public:
    explicit Counted(Store& store) noexcept : _store{store} {
      _store._merges.fetch_add(1, std::memory_order_relaxed);
    }
    ~Counted() {
      _store._merges.fetch_sub(1, std::memory_order_acq_rel);
      duckdb::ClientContext::Notify();
    }
    Counted(const Counted&) = delete;
    Counted& operator=(const Counted&) = delete;

   private:
    Store& _store;
  };

  static void End(std::shared_ptr<Merge> merge);
  bool Progress();
  MergeOutcome Commit();

  Entered _entered;
  std::shared_ptr<Store> _store;
  Counted _counted;
  irs::MergeProgress _progress;
  irs::Workers _workers;
  duckdb::TimePoint _begin;
  std::shared_ptr<const StoreVersion> _cold;
  CompactionClaims::Claim _claim;
  LayoutPtr _layout;
  irs::TrackedVector<std::shared_ptr<const StoreEntry>> _entries;
  irs::TrackedVector<irs::SegmentView> _views;
  duckdb::ReleasableMemory _releasable{
    [](auto& memory) noexcept { memory.Free(); }};
  std::optional<irs::MergeWriter> _merger;
  uint64_t _id = 0;
  MergeOrigin _origin;
  absl::Status _error;
  MergeDone _done;
  std::optional<MergeContexts::Lease> _lease;
  std::unique_ptr<irs::RunningMerge> _running;
  std::optional<MergeRegistry::Entry> _entry;
};

struct TableSnapshot {
  std::shared_ptr<Store> store;
  std::shared_ptr<const StoreVersion> state;
};

}  // namespace sdb::search
