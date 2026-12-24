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
#include <chrono>
#include <cstdint>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/task_executor.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/directory.h"
#include "catalog/log.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/walk.h"
#include "connector/file_manifest.h"
#include "search/engine.h"
#include "search/layout.h"
#include "search/maintenance.h"
#include "search/segment_claims.h"
#include "search/store_commit.h"
#include "search/store_replay.h"
#include "search/store_stats.h"
#include "search/version_chain.h"
#include "server/utils/metrics.h"

namespace sdb::search {

struct ReadView {
  const StoreVersion* version = nullptr;
  const StoreVersion* state = nullptr;
  const FileManifest* manifest = nullptr;
};

struct LayoutClaim {
  Tick transaction = 0;
  int32_t process = 0;
  std::string statement;
};

struct StaleSegments {
  std::shared_ptr<const StoreVersion> version;
  LayoutPtr layout;
  SegmentClaims::Claim claim;
  uint64_t live = 0;
};

struct SegmentReplacement {
  irs::WrittenSegment written;
  std::vector<irs::DocMap> absorbed;
};

class Store final : public catalog::Running,
                    public std::enable_shared_from_this<Store> {
 public:
  Store(catalog::Oid id, std::string path, bool read_only, LayoutPtr layout,
        std::shared_ptr<const catalog::LocationUse> location = nullptr);
  ~Store() final;

  Store(const Store&) = delete;
  Store& operator=(const Store&) = delete;

  void Start() final;
  void Dropped() noexcept final;
  bool IsDropped() const noexcept {
    return _dropped.load(std::memory_order_acquire);
  }

  catalog::Oid GetId() const noexcept { return _id; }
  void Renumber(absl::FunctionRef<catalog::Oid(catalog::Oid)> number);

  absl::Mutex& CommitMutex() const noexcept ABSL_LOCK_RETURNED(_commit_mutex) {
    return _commit_mutex;
  }

  LayoutPtr CurrentLayout() const ABSL_LOCKS_EXCLUDED(_layout_mutex);
  const LayoutPtr& LockedLayout() const noexcept;
  void SetLayout(LayoutPtr layout) noexcept ABSL_LOCKS_EXCLUDED(_layout_mutex);
  void PublishLayout(Tick tick);
  const LayoutClaim& Claimed() const noexcept;
  void Claim(LayoutClaim claim, LayoutPtr layout) noexcept;
  void EndClaim(Tick transaction) noexcept ABSL_LOCKS_EXCLUDED(_commit_mutex);
  void ClaimInstalled(Tick transaction) noexcept;

  struct ReindexReleaser {
    void operator()(Store* store) const noexcept;
  };
  using ReindexClaim = std::unique_ptr<Store, ReindexReleaser>;
  [[nodiscard]] ReindexClaim ClaimReindex(duckdb::ClientContext& context);

  std::shared_ptr<const StoreVersion> State() const;
  std::shared_ptr<const StoreVersion> State(
    catalog::WalkCounters& walks) const {
    return _versions->Latest(walks);
  }
  const search::Version<StoreVersion>& VersionAt(
    Tick snapshot, catalog::WalkCounters& walks) const {
    return _versions->At(snapshot, walks);
  }
  std::shared_ptr<const StoreVersion> SharedVersionAt(
    Tick snapshot, catalog::WalkCounters& walks) const {
    return _versions->Shared(snapshot, walks);
  }
  void PruneVersions(std::span<const Tick> running, Tick published) {
    _versions->Prune(running, published);
  }
  bool FreeVersions() { return _versions->FreeRetired(); }

  std::unique_ptr<const StoreVersion> View(const StoreVersion& state,
                                           const OwnWrites& own) const;
  StoreRead Read(const OwnWrites& own, catalog::WalkCounters& walks) const;
  std::unique_ptr<const StoreVersion> ColdView() const {
    return Build(*State(), {}, Scope::Cold);
  }
  uint64_t LiveDocs() const;
  uint64_t ByteSize() const;
  Tick LastWrite() const;
  StoreStats GetStats() const;

  void Resolve(std::shared_ptr<const irs::DocRemoval>& removal) const;
  void Resolve(std::vector<SegmentPatch>& patches) const;
  Tick Conflict(const irs::DocRemoval& removal, Tick snapshot,
                catalog::WalkCounters& walks) const;

  StoreDelta CommitDelta(const StoreCommit& commit, LoggedRows&& rows) const;
  [[nodiscard]] bool Apply(duckdb::ClientContext& context, Tick tick,
                           StoreCommit&& commit);

  std::shared_ptr<StoreEntry> SegmentEntry(HeldSegment&& segment) const;
  std::shared_ptr<StoreEntry> PieceEntry(
    HeldSegment&& piece, uint64_t first, const Layout& layout,
    std::span<const StoreEntry* const> merged) const;

  struct Piece {
    irs::SegmentSession session;
    uint64_t id = 0;
  };
  Piece StartPiece(const Layout& layout, uint64_t id) const;
  irs::SegmentSession Session(const Layout& layout) const;
  void SyncSegments() const;
  void PiecesAdded() noexcept;
  void WriteOut() ABSL_LOCKS_EXCLUDED(_write_out_mutex);
  bool OverBudget() const noexcept {
    return PieceBytes() + DirtyBytes() >=
           _segment_memory_max.load(std::memory_order_relaxed);
  }
  uint64_t InlineRowsMax() const noexcept {
    return _tasks_settings.compaction_floor_segment_bytes.load(
      std::memory_order_relaxed);
  }

  std::optional<StaleSegments> ClaimStale(duckdb::ClientContext& context,
                                          uint64_t bytes_max);
  std::shared_ptr<const StoreVersion> ReplaceSegments(
    std::span<const irs::SegmentView* const> replaced, const Layout& layout,
    std::vector<SegmentReplacement> replacements);

  class Merge;
  [[nodiscard]] std::unique_ptr<Merge> ClaimMerge(
    const irs::CompactionPolicy& policy, irs::MergeProgress progress,
    const irs::Workers& workers);
  [[nodiscard]] absl::Status VacuumCompact(duckdb::ClientContext& context,
                                           uint32_t target_segments);
  void Pack();
  bool Settle();
  bool Unsettled() const;
  ResultWithTime CleanupUnsafe();
  void RequestCleanup() noexcept;
  void AwaitStorage() const;

  const TasksSettings& GetTasksSettings() const noexcept {
    return _tasks_settings;
  }
  void NudgeCompaction() noexcept {
    _compaction_gen.fetch_add(1, std::memory_order_release);
    WakeMaintenance();
  }
  uint64_t CompactionGeneration() const noexcept {
    return _compaction_gen.load(std::memory_order_acquire);
  }

  StoreReplay& Replay() noexcept { return _replay; }
  void ScheduleRecovery(duckdb::ClientContext& context,
                        duckdb::TaskExecutor& replays);
  bool FinishReplay();
  void Break(std::string error);
  bool IsBroken() const noexcept { return !_broken.empty(); }
  void RequireReadable() const;
  bool IsDurable() const noexcept { return _on_disk && !_read_only; }
  bool IsRemote() const noexcept { return _remote; }
  void CollectFiles(irs::containers::FlatHashSet<std::string>& files) const;

  std::optional<catalog::RecordBuffer> SnapshotRecord(
    const StoreVersion& state, irs::Parallel parallel) const;

 private:
  enum class Scope : uint8_t {
    All,
    Cold,
  };
  struct Memory {
    std::shared_ptr<const StoreVersion> state;
    std::vector<const StoreEntry*> pieces;
  };
  struct Replacement {
    std::vector<uint64_t> replaced;
    std::vector<std::shared_ptr<StoreEntry>> added;
    std::vector<irs::DocMap> maps;
    StoreDelta delta;
  };
  struct GroupCompaction {
    absl::Status status;
    bool merged = false;
    bool contended = false;
  };

  const StoreVersion& Head() const noexcept { return *_versions->Head().state; }
  std::unique_ptr<const StoreVersion> Build(const StoreVersion& state,
                                            const OwnWrites& own,
                                            Scope scope) const;
  void Publish(std::shared_ptr<StoreVersion> state, Tick tick,
               bool reopened = false)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_commit_mutex);
  void CountPieces(const StoreVersion& state) noexcept;
  void ApplyOptions(const StoreOptions& options) noexcept;
  bool CloseFiles();
  absl::Status RemoveReleased();

  irs::SegmentWriterOptions MergeOptions(const Layout& layout,
                                         bool to_disk) const noexcept;
  irs::SegmentLimits Limits(const Layout& layout) const noexcept;
  irs::WrittenSegment OpenSegment(const irs::SegmentEntry& segment) const;
  irs::WrittenSegment ReplayPiece(duckdb::ClientContext& context,
                                  const Layout& layout,
                                  std::span<const StoreReplay::Chunk> chunks);

  uint64_t PieceBytes() const noexcept {
    return _piece_bytes.load(std::memory_order_relaxed);
  }
  uint64_t DirtyBytes() const noexcept {
    return _dirty_bytes.load(std::memory_order_relaxed);
  }
  Memory InMemory() const;
  Memory MergeRun() const;
  void MaintainPieces() ABSL_LOCKS_EXCLUDED(_write_out_mutex);
  bool WriteOutLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_write_out_mutex);
  bool MergePiecesLocked(std::span<const StoreEntry* const> pieces)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_write_out_mutex);
  void RewriteDirtiest();
  void RunCoalesced(std::atomic<uint64_t> Store::* requests,
                    void (*work)(Store&), std::string_view what) noexcept;

  Replacement PrepareReplace(
    std::span<const uint64_t> replaced,
    std::span<const std::span<const irs::FieldPatch>> folded,
    std::vector<std::shared_ptr<StoreEntry>>&& added,
    std::vector<irs::DocMap>&& maps, uint64_t memory_below) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_commit_mutex);
  std::shared_ptr<const StoreVersion> Replace(Tick tick,
                                              Replacement&& replacement)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_commit_mutex);
  std::shared_ptr<const StoreVersion> CommitReplace(
    std::span<const uint64_t> replaced,
    std::span<const std::span<const irs::FieldPatch>> folded,
    std::vector<std::shared_ptr<StoreEntry>> added,
    std::vector<irs::DocMap> maps, uint64_t memory_below, bool logged);
  void CommitUnlogged(absl::FunctionRef<void(Tick)> apply);
  void Reopen(Tick tick, std::span<const uint64_t> segments)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_commit_mutex);
  bool Collectable(Tick oldest) const;
  void Collect(Tick tick, Tick oldest)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_commit_mutex);

  ResultWithTime CompactUnsafe(const irs::CompactionPolicy& policy,
                               const irs::MergeProgress& progress,
                               bool& empty_compaction,
                               const irs::Workers& workers,
                               const MergeWorkers& merge);
  GroupCompaction CompactGroup(std::span<const uint64_t> ids,
                               const irs::MergeProgress& progress,
                               const irs::Workers& workers,
                               const MergeWorkers& merge);
  void AwaitMerges(duckdb::ClientContext& context);

  static constexpr uint32_t kReindexing = 1;
  static constexpr uint32_t kReindexWaiter = 2;

  catalog::Oid _id;
  const bool _on_disk;
  const bool _read_only;
  bool _remote = false;
  std::atomic<bool> _dropped{false};
  std::atomic<bool> _merge_run{false};
  std::atomic<uint32_t> _reindex_state{0};
  std::atomic<uint32_t> _merges{0};
  std::atomic<uint64_t> _segment_memory_max{0};
  std::atomic<uint64_t> _compaction_gen{0};
  std::atomic<uint64_t> _piece_bytes{0};
  std::atomic<uint64_t> _dirty_bytes{0};
  std::atomic<uint64_t> _piece_requests{0};
  std::atomic<uint64_t> _cleanup_requests{0};
  std::atomic<Tick> _storage_tick{0};
  TasksSettings _tasks_settings;
  MaintenanceCounters _maintenance;
  const std::string _memory;
  const std::string _root;
  std::shared_ptr<const catalog::LocationUse> _location;
  std::string _broken;
  std::shared_ptr<irs::ReleasedSegments> _released =
    std::make_shared<irs::ReleasedSegments>();
  std::shared_ptr<const irs::SegmentDirectory> _segments;
  std::shared_ptr<const irs::SegmentDirectory> _writes;
  std::shared_ptr<const irs::SegmentDirectory> _pieces;
  SegmentClaims _claims;
  absl::Mutex _write_out_mutex;
  mutable absl::Mutex _commit_mutex;
  LayoutClaim _claimed ABSL_GUARDED_BY(_commit_mutex);
  mutable absl::Mutex _layout_mutex;
  LayoutPtr _layout ABSL_GUARDED_BY(_layout_mutex);
  std::optional<VersionChain<StoreVersion>> _versions;
  StoreReplay _replay;
};

class Store::Merge final {
 public:
  Merge(std::shared_ptr<Store> store, const irs::CompactionPolicy& policy,
        irs::MergeProgress progress, const irs::Workers& workers);

  Merge(const Merge&) = delete;
  Merge& operator=(const Merge&) = delete;

  bool Empty() const noexcept { return _claim.Empty(); }

  static void Submit(std::unique_ptr<Merge> merge, const MergeWorkers& workers,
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

  static void End(std::unique_ptr<Merge> merge);
  bool Progress();
  MergeOutcome Commit();

  Entered _entered;
  std::shared_ptr<Store> _store;
  Counted _counted;
  std::optional<metrics::Scoped> _active;
  irs::MergeProgress _progress;
  irs::Workers _workers;
  std::chrono::steady_clock::time_point _begin;
  std::unique_ptr<const StoreVersion> _cold;
  SegmentClaims::Claim _claim;
  LayoutPtr _layout;
  std::vector<const StoreEntry*> _entries;
  std::vector<irs::SegmentView> _views;
  std::optional<irs::MergeWriter> _merger;
  uint64_t _id = 0;
  absl::Status _error;
  MergeDone _done;
  std::optional<MergeContexts::Lease> _lease;
  std::unique_ptr<irs::RunningMerge> _running;
};

struct TableSnapshot {
  std::shared_ptr<Store> store;
  std::shared_ptr<const StoreVersion> state;
};

}  // namespace sdb::search
