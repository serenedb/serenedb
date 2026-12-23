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

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/container/btree_map.h>
#include <absl/functional/function_ref.h>
#include <absl/status/status.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/merge/sort_spec.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/task_executor.hpp>
#include <iresearch/parser/column_list.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/search/scorers/scorer_options.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/database_directory.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "catalog/log.h"
#include "catalog/persistence/inverted_index.h"
#include "catalog/walk.h"
#include "connector/column_id.h"
#include "connector/file_manifest.h"
#include "search/compaction_claims.h"
#include "search/engine.h"
#include "search/maintenance.h"
#include "search/pending_version.h"
#include "search/store_commit.h"
#include "search/store_layout.h"
#include "search/store_replay.h"
#include "search/store_stats.h"
#include "search/version_chain.h"
#include "server/utils/metrics.h"

namespace duckdb {

class Catalog;
class ClientContext;
class DataChunk;

}  // namespace duckdb
namespace sdb::catalog {

using persistence::InvertedIndexSettings;

}  // namespace sdb::catalog
namespace sdb::search {

struct ReadView {
  const StoreVersion* version = nullptr;
  const StoreVersion* state = nullptr;
  const FileManifest* manifest = nullptr;
};

struct StoreSnapshots {
  duckdb::idx_t store = 0;
  std::vector<Tick> running;
  Tick oldest = 0;
};

inline const StoreSnapshots* FindSnapshots(
  std::span<const StoreSnapshots> stores, duckdb::idx_t store) noexcept {
  const auto it = absl::c_find_if(
    stores, [&](const StoreSnapshots& own) { return own.store == store; });
  return it == stores.end() ? nullptr : &*it;
}

struct SegmentReplacement {
  irs::WrittenSegment written;
  std::vector<irs::DocMap> absorbed;
};

// The iresearch index the server owns for a search table, for an inverted
// index of a DuckDB table and for an inverted index of a view. Lives in the
// SearchEngine registry keyed by its oid, not in the catalog snapshot.
class Store final : public std::enable_shared_from_this<Store>,
                    public StoreLayout {
 public:
  Store(std::shared_ptr<catalog::DatabaseDirectory> directory, std::string path,
        bool in_memory, bool read_only, duckdb::idx_t db_id, duckdb::idx_t id,
        const catalog::InvertedIndexSettings& options,
        const std::optional<irs::ScorerOptions>& top_k_scorer, bool is_new);
  Store(std::shared_ptr<catalog::DatabaseDirectory> directory, std::string path,
        bool in_memory, bool read_only, duckdb::idx_t db_id, duckdb::idx_t id,
        const catalog::SearchTableOptions& options,
        const duckdb::ColumnList& columns, std::vector<irs::SortKey> sort);
  ~Store();

  Store(const Store&) = delete;
  Store& operator=(const Store&) = delete;

  duckdb::idx_t GetId() const noexcept { return _id; }
  // The database whose attachment holds this store's catalog entry.
  duckdb::idx_t GetDatabaseId() const noexcept { return _db_id; }
  const std::string& Path() const noexcept { return _path; }
  const std::string& Root() const noexcept { return _root; }
  bool Absent() const;
  bool Opened() const noexcept { return !_root.empty(); }
  bool Remote() const noexcept { return _remote; }

  void Open();

  // A drop commits while readers may still hold this store; the destructor
  // removes its segment files once the last of them lets go. Never set on
  // shutdown or detach, where the files must survive.
  void MarkDropped() noexcept {
    if (_writes && !_read_only) {
      _dropped.store(true, std::memory_order_release);
    }
  }
  bool Dropped() const noexcept {
    return _dropped.load(std::memory_order_acquire);
  }

  std::shared_ptr<const StoreVersion> BuildSnapshot();
  void PruneVersions(std::span<const Tick> running, Tick published);
  bool FreeVersions();

  bool HasVersions() const noexcept { return static_cast<bool>(_versions); }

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
  static std::vector<irs::SegmentView> PieceView(
    std::span<const std::shared_ptr<const StoreEntry>> pieces,
    bool keep_deleted);
  uint64_t LiveDocs() const;
  uint64_t ByteSize() const;
  irs::WrittenSegment OpenSegment(const irs::SegmentEntry& segment) const;

  struct Memory {
    std::vector<std::shared_ptr<const StoreEntry>> pieces;
    uint64_t end = 0;
  };
  Memory InMemory() const;
  std::vector<std::shared_ptr<const StoreEntry>> MergeRun() const;
  bool HasMergeRun() const noexcept {
    return _merge_run.load(std::memory_order_relaxed);
  }

  std::shared_ptr<const irs::DocRemoval> Resolve(
    const std::shared_ptr<const irs::DocRemoval>& removal) const;
  std::vector<SegmentPatch> Resolve(std::vector<SegmentPatch>&& patches) const;
  Tick Conflict(const irs::DocRemoval& removal, Tick snapshot) const;
  Tick LastWrite() const noexcept {
    return _last_write.load(std::memory_order_acquire);
  }
  Tick LastRewrite() const noexcept {
    return _last_rewrite.load(std::memory_order_acquire);
  }
  void Rewritten(Tick tick) noexcept {
    _last_rewrite.store(tick, std::memory_order_release);
  }

  StoreDelta CommitDelta(const StoreCommit& commit, LoggedRows&& rows) const;
  [[nodiscard]] bool Apply(duckdb::ClientContext& context, Tick tick,
                           StoreCommit&& commit);

  Replacement PrepareReplace(
    std::span<const uint64_t> replaced,
    std::span<const std::span<const irs::FieldPatch>> folded,
    std::vector<std::shared_ptr<StoreEntry>>&& added,
    std::vector<irs::DocMap>&& maps, uint64_t memory_below) const;
  std::shared_ptr<const StoreVersion> Replace(Tick tick,
                                              Replacement&& replacement);
  std::shared_ptr<StoreEntry> SegmentEntry(irs::WrittenSegment&& segment) const;
  std::shared_ptr<const StoreVersion> ForkVersion(
    const StoreVersion& source) const ABSL_LOCKS_EXCLUDED(_state_mutex);

  std::shared_ptr<Lineage> ForkLineage() ABSL_LOCKS_EXCLUDED(_state_mutex);
  void SetOrigin(std::shared_ptr<PendingVersion> origin)
    ABSL_LOCKS_EXCLUDED(_state_mutex);
  void RequestMaterialize() noexcept;
  void MaterializePending() ABSL_LOCKS_EXCLUDED(_state_mutex);
  uint64_t FrozenMemory() const ABSL_LOCKS_EXCLUDED(_state_mutex);
  void Pin(std::span<const uint64_t> ids) { _claims.Pin(ids); }
  void Unpin(std::span<const uint64_t> ids) noexcept { _claims.Unpin(ids); }
  bool LogsStorage() const noexcept { return !_in_memory && !OwnerDropped(); }
  size_t FitSegment(
    std::span<const std::shared_ptr<const StoreEntry>> pieces) const;
  VersionOutput WriteOutput(
    std::span<const std::shared_ptr<const StoreEntry>> entries,
    const irs::IndexFieldOptions* options, bool pieces) const;
  std::optional<Replacement> PrepareAdoption(
    const VersionOutputs& version, const irs::IndexFieldOptions* own) const
    ABSL_LOCKS_EXCLUDED(_state_mutex);
  void Adopt(Tick tick, std::optional<Replacement>&& adoption,
             const PendingVersion& version) ABSL_LOCKS_EXCLUDED(_state_mutex);
  std::shared_ptr<StoreEntry> PieceEntry(
    irs::WrittenSegment piece, uint64_t first,
    std::span<const std::shared_ptr<const StoreEntry>> merged) const;

  void Reopen(Tick tick, std::span<const uint64_t> segments)
    ABSL_LOCKS_EXCLUDED(_state_mutex);

  bool Collectable(Tick oldest) const;
  void Collect(Tick tick, Tick oldest);
  void SetConfig(std::shared_ptr<const catalog::InvertedIndexConfig> config)
    ABSL_LOCKS_EXCLUDED(_state_mutex);
  void PublishConfig(Tick tick) ABSL_LOCKS_EXCLUDED(_state_mutex);

  absl::Mutex& CommitMutex() const noexcept ABSL_LOCK_RETURNED(_commit_mutex) {
    return _commit_mutex;
  }

  bool Unsettled() const;

  std::shared_ptr<const StoreVersion> HeadState() const
    ABSL_LOCKS_EXCLUDED(_state_mutex);

  void Recover(std::vector<std::shared_ptr<StoreEntry>> entries,
               uint64_t memory_end,
               std::shared_ptr<const FileManifest> manifest);

  struct Piece {
    irs::SegmentSession session;
    uint64_t id = 0;
  };
  Piece StartPiece();
  void WriteOut();
  void PiecesAdded() noexcept;
  uint64_t PieceBytes() const noexcept {
    return _piece_bytes.load(std::memory_order_relaxed);
  }
  uint64_t DirtyBytes() const noexcept {
    return _dirty_bytes.load(std::memory_order_relaxed);
  }
  bool OverBudget() const noexcept {
    return PieceBytes() + DirtyBytes() >= _segment_memory_max;
  }
  uint64_t InlineRowsMax() noexcept {
    return GetTasksSettings().compaction_floor_segment_bytes.load(
      std::memory_order_relaxed);
  }
  void SyncSegments() const;
  void RewriteDirtiest();

  irs::SegmentSession Session() const;
  irs::SegmentLimits Limits() const noexcept;
  irs::SegmentWriterOptions MergeOptions(const irs::IndexFieldOptions* options,
                                         bool to_disk) const;

  void StartTasks();
  void ApplyOptions(const catalog::InvertedIndexSettings& options);
  void ApplyOptions(const catalog::SearchTableOptions& options) {
    SetTasksSettings(options);
  }

  class Merge;

  [[nodiscard]] std::shared_ptr<Merge> Claim(
    const irs::CompactionPolicy& policy, irs::MergeProgress progress,
    std::shared_ptr<const irs::IndexFieldOptions> field_options,
    const irs::Workers& workers);

  ResultWithTime CompactUnsafe(
    const irs::CompactionPolicy& policy, const irs::MergeProgress& progress,
    bool& empty_compaction,
    std::shared_ptr<const irs::IndexFieldOptions> field_options,
    const irs::Workers& workers, const MergeWorkers& merge);
  ResultWithTime CleanupUnsafe();
  void RequestCleanup() noexcept;

  // The field options a background merge encodes against, pinned for it; null
  // once the store's definition is gone.
  std::shared_ptr<const irs::IndexFieldOptions> CompactionOptions();

  bool Settle();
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

  CompactionClaims::FloorGuard ArmCompactionFloor(
    duckdb::ClientContext& context);
  void AwaitMerges(duckdb::ClientContext& context);
  std::shared_ptr<const StoreVersion> ReplaceSegments(
    std::span<const irs::SegmentView* const> replaced,
    std::vector<SegmentReplacement> replacements);

  StoreReplay* Replay();
  void CollectFiles(irs::containers::FlatHashSet<std::string>& files) const;
  void ScheduleRecovery(duckdb::ClientContext& context,
                        duckdb::TaskExecutor& replays, RecoveryShares& shares);
  void ScheduleInherited(duckdb::ClientContext& context,
                         duckdb::TaskExecutor& replays, RecoveryShares& shares);
  bool FinishReplay();
  std::shared_ptr<StoreVersion> RecoveredVersion(
    const ReplayVersion& version, const RecoveryShares& shares,
    const irs::containers::FlatHashSet<uint64_t>& held) const;
  std::shared_ptr<const StoreVersion> PreloadState() const;

  bool OwnsFiles() const noexcept { return _on_disk && !_read_only; }
  std::span<const irs::SortKey> Sort() const noexcept { return _sort; }
  std::shared_ptr<const StoreVersion> SnapshotState(
    Tick snapshot, catalog::WalkCounters& walks);
  StoreDelta CarryDelta(const StoreVersion& state,
                        irs::Parallel parallel) const;
  std::optional<std::vector<StoreDelta>> SnapshotDeltas(
    const StoreVersion* base, std::span<const PendingVersion* const> versions,
    const StoreVersion& state) const;
  irs::CompactingSegments InheritedSegments() const;
  std::shared_ptr<PendingVersion> Origin() const
    ABSL_LOCKS_EXCLUDED(_state_mutex);

 private:
  template<typename Options>
  void SetTasksSettings(const Options& options) {
    absl::MutexLock lock{&_settings_mutex};
    _tasks_settings.compaction_interval_msec = options.compaction_interval_ms;
    _tasks_settings.compaction_max_segments = options.compaction_max_segments;
    _tasks_settings.compaction_max_segments_bytes =
      options.compaction_max_segments_bytes;
    _tasks_settings.compaction_floor_segment_bytes =
      options.compaction_floor_segment_bytes;
  }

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
  void Publish(std::shared_ptr<StoreVersion> state, Tick tick, Tick layout)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_state_mutex);
  void CountPieces(const StoreVersion& state) noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_state_mutex);
  uint64_t FrozenMemoryLocked() const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_state_mutex);
  StoreStats VersionStats() const;
  void OpenVersions(std::shared_ptr<const catalog::InvertedIndexConfig> config);

  struct GroupCompaction {
    absl::Status status;
    bool merged = false;
    bool contended = false;
  };

  GroupCompaction CompactGroup(std::span<const uint64_t> ids,
                               const irs::MergeProgress& progress,
                               const irs::Workers& workers,
                               const MergeWorkers& merge);

  void OpenWriter();
  void EnsureOpen();
  bool CloseFiles();
  absl::Status RemoveReleased();
  void RemoveReleasedFiles();
  bool OwnerDropped() const noexcept {
    return Dropped() || _directory->Dropped();
  }
  std::shared_ptr<const StoreVersion> CommitReplace(
    std::span<const uint64_t> replaced,
    std::span<const std::span<const irs::FieldPatch>> folded,
    std::vector<std::shared_ptr<StoreEntry>> added,
    std::vector<irs::DocMap> maps, uint64_t memory_below, bool logged);
  void CommitUnlogged(absl::FunctionRef<void(Tick)> apply);
  void SchedulePiece(duckdb::ClientContext& context,
                     duckdb::TaskExecutor& replays, StoreReplay::Piece& piece);
  irs::WrittenSegment ReplayPiece(duckdb::ClientContext& context,
                                  std::span<const StoreReplay::Chunk> chunks);
  void MaintainPieces();
  void RunCoalesced(std::atomic<uint64_t> Store::* requests,
                    void (*work)(Store&), std::string_view what) noexcept;
  bool WriteOutLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_write_out_mutex);
  bool MergePiecesLocked(
    std::span<const std::shared_ptr<const StoreEntry>> pieces)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_write_out_mutex);

  absl::Mutex _settings_mutex;
  TasksSettings _tasks_settings;
  MaintenanceCounters _maintenance;
  std::atomic<uint64_t> _compaction_gen{0};
  duckdb::idx_t _db_id;
  std::shared_ptr<catalog::DatabaseDirectory> _directory;
  std::string _path;
  std::string _root;
  std::shared_ptr<irs::ReleasedSegments> _released =
    std::make_shared<irs::ReleasedSegments>();
  std::shared_ptr<irs::SegmentRegistry> _registry;
  bool _in_memory;
  bool _read_only;
  std::atomic<bool> _dropped{false};
  std::atomic<uint64_t> _segment_memory_max;
  std::atomic<uint32_t> _segment_docs_max{0};
  std::unique_ptr<irs::Scorer> _topk_scorer;
  std::shared_ptr<const irs::SegmentDirectory> _segments;
  std::shared_ptr<const irs::SegmentDirectory> _writes;
  std::shared_ptr<const irs::SegmentDirectory> _pieces;
  CompactionClaims _claims;
  absl::Mutex _write_out_mutex;
  std::atomic<Tick> _storage_tick{0};
  std::vector<irs::SortKey> _sort;
  mutable absl::Mutex _state_mutex;
  std::shared_ptr<const catalog::InvertedIndexConfig> _config
    ABSL_GUARDED_BY(_state_mutex);
  std::shared_ptr<Lineage> _lineage ABSL_GUARDED_BY(_state_mutex);
  std::shared_ptr<PendingVersion> _origin ABSL_GUARDED_BY(_state_mutex);
  std::optional<VersionChain<StoreVersion>> _versions;
  std::atomic<Tick> _last_write{0};
  std::atomic<Tick> _last_rewrite{0};
  mutable absl::Mutex _commit_mutex;
  std::atomic<uint64_t> _piece_bytes{0};
  std::atomic<uint64_t> _dirty_bytes{0};
  std::atomic<bool> _merge_run{false};
  bool _on_disk = false;
  bool _remote = false;
  std::atomic<uint64_t> _piece_requests{0};
  std::atomic<uint64_t> _cleanup_requests{0};
  std::atomic<uint64_t> _materialize_requests{0};
  std::atomic<uint32_t> _merges{0};
  StoreReplay _replay;

#ifdef SDB_DEV
  // Dev-only tripwire: asserts StartTasks runs at most once, so a bug can't
  // spawn competing maintenance loops.
  std::atomic<bool> _tasks_started{false};
#endif
};

class Store::Merge final {
 public:
  Merge(std::shared_ptr<Store> store, const irs::CompactionPolicy& policy,
        irs::MergeProgress progress,
        std::shared_ptr<const irs::IndexFieldOptions> field_options,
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
  std::optional<metrics::Scoped> _active;
  std::shared_ptr<const irs::IndexFieldOptions> _field_options;
  irs::MergeProgress _progress;
  irs::Workers _workers;
  std::chrono::steady_clock::time_point _begin;
  std::shared_ptr<const StoreVersion> _cold;
  CompactionClaims::Claim _claim;
  std::vector<std::shared_ptr<const StoreEntry>> _entries;
  std::vector<irs::SegmentView> _views;
  irs::MergeWriter _merger;
  uint64_t _id = 0;
  absl::Status _error;
  MergeDone _done;
  std::optional<MergeContexts::Lease> _lease;
  std::unique_ptr<irs::RunningMerge> _running;
};

struct TableSnapshot {
  std::shared_ptr<Store> store;
  std::shared_ptr<const StoreVersion> state;
  std::shared_ptr<PendingVersion> origin;
};

std::optional<StoreDelta> DiffStates(
  const StoreVersion* from, const StoreVersion& to,
  const irs::containers::FlatHashSet<irs::field_id>& stored);

}  // namespace sdb::search
