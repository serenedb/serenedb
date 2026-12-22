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

#include "search/store.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_order.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/database_file_opener.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/block_manager.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/transaction/meta_transaction.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <optional>
#include <utility>

#include "catalog/catalog.h"
#include "catalog/pins.h"
#include "catalog/record.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/constraint_keys.h"
#include "connector/search_sink_writer.hpp"
#include "connector/term_dict.h"
#include "pg/connection_context.h"
#include "search/engine.h"
#include "search/log_entry.h"
#include "search/scorer_options.h"
#include "search/store_version.h"
#include "search/task.h"
#include "search/version_chain.tpp"
#include "server/utils/lifecycle.h"

namespace sdb::search {
namespace {

uint64_t MillisSince(std::chrono::steady_clock::time_point begin) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
           std::chrono::steady_clock::now() - begin)
    .count();
}

std::string MemoryRoot(duckdb::idx_t db_id, duckdb::idx_t id) {
  return duckdb::FileSystem::JoinPath(
    absl::StrCat(duckdb::MemoryFileSystem::PREFIX, db_id), absl::StrCat(id));
}

template<typename Visit>
void VisitSegmentFiles(const StoreVersion& state, Visit&& visit) {
  for (const auto& entry : state.entries) {
    if (!entry->piece) {
      for (auto& file : irs::SegmentFileNames(entry->segment->Files())) {
        visit(std::move(file));
      }
    }
  }
}

std::vector<std::string> UnpinnedFiles(
  const std::string& root, std::vector<irs::ReleasedSegment>& segments) {
  auto& pins = catalog::Pins::Get();
  std::vector<std::string> files;
  std::erase_if(segments, [&](const irs::ReleasedSegment& segment) {
    auto names = irs::SegmentFileNames(segment.name, segment.kinds);
    uint64_t id = 0;
    if (irs::ParseSegmentId(segment.name, id) &&
        pins.ParkIfHeld(root, id, names)) {
      return true;
    }
    absl::c_move(names, std::back_inserter(files));
    return false;
  });
  return files;
}

void RemoveUnpinned(const std::string& root, irs::ReleasedSegments& released) {
  auto segments = released.Take();
  const auto files = UnpinnedFiles(root, segments);
  if (!irs::RemoveIndexFiles(catalog::StorageFileSystem(), root, files)) {
    released.Return(std::move(segments));
  }
}

bool RemoveSegments(const std::string& root,
                    std::vector<irs::ReleasedSegment> segments) {
  auto& fs = catalog::StorageFileSystem();
  const auto files = UnpinnedFiles(root, segments);
  SDB_IF_FAILURE("pause_removal_midway") {
    if (!files.empty()) {
      fs.RemoveFile(fs.JoinPath(root, *absl::c_min_element(files)));
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_removal_midway");
  }
  SDB_IF_FAILURE("storage_removal_fails") { return false; }
  return irs::RemoveIndexFiles(fs, root, files);
}

struct RecoveryTask final : duckdb::BaseExecutorTask {
  RecoveryTask(duckdb::TaskExecutor& executor, absl::AnyInvocable<void()> run)
    : BaseExecutorTask{executor}, run{std::move(run)} {}

  void ExecuteTask() final { run(); }

  std::string TaskType() const final { return "SearchRecovery"; }

  absl::AnyInvocable<void()> run;
};

std::vector<irs::DocMap> MergeMaps(
  std::span<const std::shared_ptr<const StoreEntry>> entries,
  std::span<const irs::SegmentView> views, const irs::MergeWriter& merger,
  uint64_t target, bool sorted) {
  std::vector<irs::DocMap> maps;
  maps.reserve(views.size());
  for (size_t i = 0; i != views.size(); ++i) {
    const irs::DocMap whole{
      .source = views[i].Id(),
      .target = target,
      .mask = views[i].Deleted() ? entries[i]->deleted : nullptr,
      .rank_end = views[i].LiveDocs(),
      .base = merger.Base(i),
    };
    if (sorted) {
      const auto& id_map = merger[i].remap.id_map;
      SDB_ASSERT(!id_map.empty());
      irs::AppendDocMaps(whole, id_map, maps);
    } else {
      maps.push_back(whole);
    }
  }
  return maps;
}

std::vector<uint64_t> Ids(
  std::span<const std::shared_ptr<const StoreEntry>> entries) {
  std::vector<uint64_t> ids;
  ids.reserve(entries.size());
  for (const auto& entry : entries) {
    ids.push_back(entry->Id());
  }
  return ids;
}

std::vector<std::span<const irs::FieldPatch>> Folded(
  std::span<const std::shared_ptr<const StoreEntry>> entries) {
  std::vector<std::span<const irs::FieldPatch>> folded;
  folded.reserve(entries.size());
  for (const auto& entry : entries) {
    folded.push_back(entry->patches ? entry->patches->Fields()
                                    : std::span<const irs::FieldPatch>{});
  }
  return folded;
}

irs::CompactionPolicy AmongNeighbours(const irs::CompactionPolicy& policy,
                                      const StoreVersion& cold) {
  return
    [&](irs::Compaction& candidates, std::span<const irs::SegmentView> segments,
        const irs::CompactingSegments& busy) {
      SDB_ASSERT(segments.size() == cold.entries.size());
      size_t begin = 0;
      for (size_t g = 0; g <= cold.gaps.size() && candidates.empty(); ++g) {
        const auto end = g < cold.gaps.size() ? cold.gaps[g] : segments.size();
        if (begin == end) {
          continue;
        }
        policy(candidates, segments.subspan(begin, end - begin), busy);
        const auto apart = absl::c_adjacent_find(
          candidates,
          [](const auto* lhs, const auto* rhs) { return lhs + 1 != rhs; });
        if (apart != candidates.end()) {
          candidates.erase(apart + 1, candidates.end());
        }
        begin = end;
      }
    };
}

std::vector<std::vector<uint64_t>> MergeBuckets(const StoreVersion& state,
                                                size_t target) {
  const auto segments = state.Segments();
  const auto total = state.LiveDocs();
  std::vector<std::vector<uint64_t>> buckets(target);
  uint64_t live = 0;
  size_t bucket = 0;
  for (size_t i = 0; i != segments.size(); ++i) {
    SDB_ASSERT(live < total);
    if (!state.insertion_order) {
      bucket = i % target;
    } else if (i != 0) {
      const auto left = std::min(target, segments.size() - i);
      bucket =
        std::min(bucket + 1, std::max(live * target / total, target - left));
    }
    live += segments[i].LiveDocs();
    buckets[bucket].push_back(segments[i].Id());
  }
  return buckets;
}

size_t SortedMergeInputsMax() {
  SDB_IF_FAILURE("sorted_merge_4_inputs_max") { return 4; }
  return irs::kSortedMergeInputsMax;
}

irs::WrittenSegment RunMerge(irs::MergeWriter& merger, uint64_t id,
                             bool presorted = true) {
  auto& engine = GetSearchEngine();
  const auto merge = engine.BackgroundMerges();
  const auto workers = engine.BackgroundWorkers(merge.threads);
  const MergeContexts::Lease context{engine.Merges(), merge};
  auto merged =
    merger.Flush(*context, id, [] { return true; }, &workers, presorted);
  SDB_ASSERT(merged);
  return std::move(*merged);
}

}  // namespace

irs::SegmentWriterOptions Store::MergeOptions(
  const irs::IndexFieldOptions* options, bool to_disk) const {
  return {
    .scorer = _topk_scorer.get(),
    .field_options = options,
    .sort = to_disk && !_sort.empty() ? &_sort : nullptr,
  };
}

Store::Store(std::shared_ptr<catalog::DatabaseDirectory> directory,
             std::string path, bool in_memory, bool read_only,
             duckdb::idx_t db_id, duckdb::idx_t id,
             const catalog::InvertedIndexSettings& options,
             const std::optional<irs::ScorerOptions>& top_k_scorer, bool is_new)
  : StoreLayout{id, top_k_scorer},
    _db_id{db_id},
    _directory{std::move(directory)},
    _path{std::move(path)},
    _in_memory{in_memory},
    _read_only{read_only},
    _segment_memory_max{options.segment_memory_max},
    _segment_docs_max{options.segment_docs_max} {
  SDB_ASSERT(id != 0);
  SetTasksSettings(options);
  if (TopKScorer()) {
    _topk_scorer = MakeScorer(*TopKScorer());
  }
  if (is_new) {
    Open();
  }
}

Store::Store(std::shared_ptr<catalog::DatabaseDirectory> directory,
             std::string path, bool in_memory, bool read_only,
             duckdb::idx_t db_id, duckdb::idx_t id,
             const catalog::SearchTableOptions& options,
             const duckdb::ColumnList& columns, std::vector<irs::SortKey> sort)
  : StoreLayout{id,
                options.optimize_top_k.empty()
                  ? std::nullopt
                  : std::optional{ParseScorerExpression(
                      nullptr, options.optimize_top_k)},
                columns, options.row_group_size, options.block_size},
    _db_id{db_id},
    _directory{std::move(directory)},
    _path{std::move(path)},
    _in_memory{in_memory},
    _read_only{read_only},
    _segment_memory_max{options.segment_memory_max},
    _sort{std::move(sort)} {
  if (TopKScorer()) {
    _topk_scorer = MakeScorer(*TopKScorer());
  }
  SetTasksSettings(options);
  ResetConfig();
}

Store::~Store() {
  const bool dropped = OwnerDropped() && OwnsFiles();
  const bool tidy = !OwnsFiles() || OwnerDropped() || CloseFiles();
  _versions.reset();
  _writes.reset();
  _pieces.reset();
  _segments.reset();
  if (dropped) {
    catalog::BeginStorageWork();
    _released->Drop(
      [root = _root](std::vector<irs::ReleasedSegment> segments) noexcept {
        catalog::RemoveStorage(
          root, [root, segments = std::move(segments)] mutable {
            return RemoveSegments(root, std::move(segments));
          });
      });
  } else {
    _released->Close();
  }
  if (!_root.empty()) {
    catalog::RemoveTree(MemoryRoot(_db_id, _id));
  }
  if (OwnsFiles()) {
    catalog::EndStorageWork(tidy);
  }
}

bool Store::CloseFiles() {
  if (!_versions) {
    return false;
  }
  const auto head = HeadState();
  _versions.reset();
  _writes.reset();
  RemoveUnpinned(_root, *_released);
  _released->Close();
  return _released->Empty();
}

void Store::Open() {
  auto& db = irs::Runtime::Get().Db();
  auto& fs = catalog::StorageFileSystem();
  _on_disk = !_in_memory;
  const auto memory = MemoryRoot(_db_id, _id);
  _root = _on_disk ? _path : fs.JoinPath(memory, "segments");
  _remote = duckdb::DatabaseFileSystem::IsRemote(_root);
  if (OwnsFiles()) {
    catalog::BeginStorageWork();
  }
  const bool detached = _on_disk && _read_only;
  const auto hnsw = std::make_shared<irs::HnswBases>();
  _segments = std::make_shared<const irs::SegmentDirectory>(
    db, fs, _root, detached ? nullptr : _released, hnsw, !OwnsFiles());
  _writes = detached
              ? std::make_shared<const irs::SegmentDirectory>(
                  db, fs, fs.JoinPath(memory, "segments"), nullptr, hnsw, true)
              : _segments;
  {
    WithPublishedConfig([&](const auto& config) { OpenVersions(config); });
  }
  if (IsSearchTable()) {
    _pieces = std::make_shared<const irs::SegmentDirectory>(
      db, fs, fs.JoinPath(memory, "pieces"), nullptr, hnsw, true);
  }
}

void Store::EnsureOpen() {
  if (!Opened()) {
    Open();
  }
}

bool Store::Absent() const {
  return _on_disk && !duckdb::Path::IsRemote(_path) &&
         !catalog::StorageFileSystem().DirectoryExists(_path);
}

void Store::SyncSegments() const {
  SDB_IF_FAILURE("search_sync_segments_fails") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  if (_on_disk) {
    catalog::StorageFileSystem().SyncDirectory(_root);
  }
}

void Store::PruneVersions(std::span<const Tick> running, Tick published) {
  if (_versions) {
    Versions().Prune(running, published);
  }
}

bool Store::FreeVersions() { return _versions && Versions().FreeRetired(); }

std::shared_ptr<const StoreVersion> Store::BuildSnapshot() {
  SDB_ASSERT(_versions);
  WriteOut();
  return ColdView();
}

bool Store::Settle() {
  if (!_versions || !Unsettled()) {
    return false;
  }
  WriteOut();
  return true;
}

void Store::Pack() {
  SDB_ASSERT(_versions);
  auto& fs = catalog::StorageFileSystem();
  const auto state = State();
  std::vector<uint64_t> laid_out;
  for (const auto& entry : state->entries) {
    const auto& files = entry->segment->Files();
    if (entry->Piece() || files.kinds == 0) {
      continue;
    }
    const auto names = irs::SegmentFileNames(files);
    std::vector<std::string> paths;
    paths.reserve(names.size());
    for (const auto& name : names) {
      paths.push_back(fs.JoinPath(_root, name));
    }
    if (fs.OpenBlockFile(paths.front())) {
      fs.Compact(paths);
      laid_out.push_back(entry->Id());
    }
  }
  if (!laid_out.empty()) {
    SDB_PARK_ONCE_ON_FAILURE("pause_pack_before_reopen");
    CommitUnlogged([&](Tick tick) { Reopen(tick, laid_out); });
  }
}

irs::SegmentLimits Store::Limits() const noexcept {
  irs::SegmentLimits limits;
  if (const auto docs = _segment_docs_max.load(std::memory_order_relaxed);
      docs != 0) {
    limits.docs = std::min<uint32_t>(docs, irs::doc_limits::kMaxDocs);
  }
  if (!IsSearchTable()) {
    SDB_IF_FAILURE("segment_1000_docs_max") { limits.docs = 1000; }
  }
  if (const auto memory = _segment_memory_max.load(std::memory_order_relaxed);
      memory != 0) {
    limits.memory = memory;
  }
  return limits;
}

irs::SegmentSession Store::Session() const {
  SDB_ASSERT(_writes);
  return {_writes,
          {
            .scorer = _topk_scorer.get(),
            .workers = &BuildWorkers(),
            .sort = _sort.empty() ? nullptr : &_sort,
          },
          *catalog::SegmentIds(),
          Limits()};
}

irs::SegmentSession Store::WaitingSession() const {
  SDB_ASSERT(_pieces);
  return {_pieces,
          {.workers = &BuildWorkers(), .columns_only = true},
          *catalog::SegmentIds(),
          {}};
}

std::vector<irs::WrittenSegment> Store::TakeWaiting(
  irs::SegmentSession& session) const {
  const auto flushed = session.Flush(/*sync=*/false);
  std::vector<irs::WrittenSegment> segments{flushed.begin(), flushed.end()};
  session.Abort();
  for (const auto& written : segments) {
    irs::RemoveIndexFiles(catalog::StorageFileSystem(), _pieces->Root(),
                          irs::SegmentFileNames(written.segment->Files()));
  }
  return segments;
}

Store::Piece Store::StartPiece() {
  SDB_ASSERT(_pieces);
  Piece piece{
    .session = {_pieces,
                {.scorer = _topk_scorer.get(), .workers = &BuildWorkers()},
                *catalog::SegmentIds(),
                Limits()},
    .id = irs::NextSegmentId(*catalog::SegmentIds()),
  };
  piece.session.SetHot(piece.id);
  return piece;
}

void Store::PiecesAdded() noexcept {
  if (PieceBytes() + DirtyBytes() < _segment_memory_max && !HasMergeRun()) {
    return;
  }
  RunCoalesced(
    &Store::_piece_requests, [](Store& store) { store.MaintainPieces(); },
    "writing out the rows it holds in memory");
}

void Store::RunCoalesced(std::atomic<uint64_t> Store::* requests,
                         void (*work)(Store&), std::string_view what) noexcept {
  auto& runtime = irs::Runtime::Get();
  if (lifecycle::IsStopping() || runtime.IsStopping() ||
      (this->*requests).fetch_add(1, std::memory_order_acq_rel) != 0) {
    return;
  }
  try {
    runtime
      .Run([weak = weak_from_this(), requests, work, what] {
        const auto store = weak.lock();
        if (!store) {
          return;
        }
        auto& counter = (*store).*requests;
        auto pending = counter.load(std::memory_order_acquire);
        do {
          try {
            work(*store);
          } catch (const std::exception& e) {
            counter.store(0, std::memory_order_release);
            SDB_WARN(SEARCH, "table ", store->_id, ": ", what,
                     " failed: ", duckdb::ErrorData{e}.RawMessage());
            return;
          }
          pending =
            counter.fetch_sub(pending, std::memory_order_acq_rel) - pending;
        } while (pending != 0);
      })
      .Detach();
  } catch (...) {
    (this->*requests).store(0, std::memory_order_release);
  }
}

void Store::MaintainPieces() {
  if (!_pieces || OwnerDropped()) {
    return;
  }
  for (;;) {
    absl::MutexLock lock{&_write_out_mutex};
    const auto pieces = PieceBytes();
    const auto dirty = DirtyBytes();
    if (pieces + dirty < _segment_memory_max) {
      const auto run = MergeRun();
      if (run.empty() || !MergePiecesLocked(run)) {
        return;
      }
      continue;
    }
    if (pieces < dirty) {
      break;
    }
    WriteOutLocked();
  }
  RewriteDirtiest();
}

void Store::RewriteDirtiest() {
  SDB_ASSERT(_versions);
  if (OwnerDropped()) {
    return;
  }
  uint64_t target = 0;
  uint64_t most = 0;
  for (const auto& entry : State()->entries) {
    if (entry->piece) {
      continue;
    }
    uint64_t bytes = entry->deleted_bytes;
    if (entry->patches) {
      for (const auto& patch : entry->patches->Fields()) {
        bytes += patch.patch->Bytes();
      }
    }
    if (bytes > most) {
      most = bytes;
      target = entry->Id();
    }
  }
  auto options = CompactionOptions();
  SDB_ASSERT(options);
  if (most == 0) {
    return;
  }
  const irs::CompactionPolicy fold =
    [target](irs::Compaction& candidates,
             std::span<const irs::SegmentView> segments,
             const irs::CompactingSegments& busy) {
      for (const auto& segment : segments) {
        if (segment.Id() == target && !busy.contains(target)) {
          candidates.push_back(&segment);
          return;
        }
      }
    };
  auto& engine = GetSearchEngine();
  const auto merge = engine.BackgroundMerges();
  Merge::Submit(Claim(
                  fold, [] { return true; }, std::move(options),
                  engine.BackgroundWorkers(merge.threads)),
                merge, [weak = weak_from_this()](const MergeOutcome& outcome) {
                  if (!outcome.merged) {
                    return;
                  }
                  if (const auto store = weak.lock()) {
                    store->PiecesAdded();
                  }
                });
}

bool Store::MergePiecesLocked(
  std::span<const std::shared_ptr<const StoreEntry>> pieces) {
  const auto field_options = CompactionOptions();
  SDB_ASSERT(field_options);
  const auto views = Store::PieceView(pieces, /*keep_deleted=*/true);
  const auto id = irs::NextSegmentId(*catalog::SegmentIds());
  uint64_t docs = 0;
  for (const auto& piece : pieces) {
    docs += piece->Docs();
  }
  irs::MergeWriter merger{_pieces,
                          MergeOptions(field_options.get(), /*to_disk=*/false)};
  merger.Reset(views);
  irs::WrittenSegment written;
  if (docs < field_options->row_group_size) {
    written = merger.FlushPiece(id);
  } else {
    written = RunMerge(merger, id);
    if (written.segment) {
      irs::RemoveIndexFiles(catalog::StorageFileSystem(), _pieces->Root(),
                            irs::SegmentFileNames(written.segment->Files()));
    }
  }
  if (!written.segment) {
    return false;
  }
  auto maps = MergeMaps(pieces, views, merger, id, /*sorted=*/false);
  std::vector<std::shared_ptr<StoreEntry>> added;
  added.push_back(
    PieceEntry(std::move(written), pieces.front()->first, pieces));
  CommitReplace(Ids(pieces), Folded(pieces), std::move(added), std::move(maps),
                0, /*logged=*/false);
  SDB_PARK_ONCE_ON_FAILURE("pause_search_pieces_merged");
  return true;
}

std::shared_ptr<const StoreVersion> Store::CommitReplace(
  std::span<const uint64_t> replaced,
  std::span<const std::span<const irs::FieldPatch>> folded,
  std::vector<std::shared_ptr<StoreEntry>> added, std::vector<irs::DocMap> maps,
  uint64_t memory_below, bool logged) {
  SDB_ASSERT(!_read_only);
  absl::c_sort(maps, irs::kBySourceRank);
  std::optional<Store::Replacement> prepared;
  std::shared_ptr<const StoreVersion> published;
  catalog::Transactions::Get().CommitStorage(
    CommitMutex(),
    [&] {
      prepared.emplace(PrepareReplace(replaced, folded, std::move(added),
                                      std::move(maps), memory_below));
      std::optional<catalog::RecordBuffer> record;
      if (logged && !_in_memory && !OwnerDropped() && !Empty(prepared->delta)) {
        record = catalog::SearchRecord(_db_id, _id, prepared->delta);
      }
      return record;
    },
    [&](Tick tick) {
      published = Replace(tick, std::move(*prepared));
      _storage_tick.store(tick, std::memory_order_release);
      QueueReleaseCleanup(shared_from_this(), tick);
    });
  return published;
}

void Store::CommitUnlogged(absl::FunctionRef<void(Tick)> apply) {
  catalog::Transactions::Get().CommitStorage(
    CommitMutex(), [] { return std::optional<catalog::RecordBuffer>{}; },
    [&](Tick tick) {
      apply(tick);
      _storage_tick.store(tick, std::memory_order_release);
    });
}

void Store::WriteOut() {
  if (!_versions || !_pieces || OwnerDropped()) {
    return;
  }
  absl::MutexLock lock{&_write_out_mutex};
  while (WriteOutLocked()) {
  }
}

bool Store::WriteOutLocked() {
  auto memory = InMemory();
  auto& pieces = memory.pieces;
  if (pieces.empty()) {
    return false;
  }
  bool rest = false;
  uint64_t docs = 0;
  for (size_t i = 0; i < pieces.size(); ++i) {
    docs += pieces[i]->Docs();
    if (docs > irs::doc_limits::kMaxDocs || i == memory.neighbours ||
        (!_sort.empty() && i == irs::kSortedMergeInputsMax)) {
      SDB_ASSERT(i != 0);
      memory.end = pieces[i]->first;
      pieces.resize(i);
      rest = true;
      break;
    }
  }
  const auto field_options = CompactionOptions();
  const auto views = Store::PieceView(pieces, /*keep_deleted=*/false);
  const auto id = irs::NextSegmentId(*catalog::SegmentIds());
  irs::MergeWriter merger{_writes,
                          MergeOptions(field_options.get(), /*to_disk=*/true)};
  merger.Reset(views);
  auto written = RunMerge(merger, id, /*presorted=*/false);
  SDB_IF_FAILURE("search_cleanup_during_write_out") {
    RemoveUnpinned(_root, *_released);
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_search_write_out");
  std::vector<std::shared_ptr<StoreEntry>> added;
  std::vector<irs::DocMap> maps;
  if (written.segment) {
    irs::SyncSegments({&written, 1});
    maps = MergeMaps(pieces, views, merger, id, !_sort.empty());
    added.push_back(SegmentEntry(std::move(written)));
  }
  SyncSegments();
  CommitReplace(Ids(pieces), Folded(pieces), std::move(added), std::move(maps),
                memory.end, /*logged=*/true);
  NudgeCompaction();
  return rest;
}

std::shared_ptr<const StoreVersion> Store::SnapshotState(
  Tick snapshot, catalog::WalkCounters& walks) {
  EnsureOpen();
  if (!_versions || _in_memory) {
    return nullptr;
  }
  const auto& version = VersionAt(snapshot, walks);
  return version.tick <= snapshot ? version.state : nullptr;
}

catalog::RecordBuffer Store::SnapshotRecord(const StoreVersion& state,
                                            irs::Parallel parallel) const {
  const auto stored = TableColumnIds();
  StoreDelta delta;
  if (state.insertion_order) {
    delta.insertion_order = 0;
  }
  for (const auto& entry : state.entries) {
    const auto deleted =
      entry->deleted && !entry->deleted->Empty() ? entry->deleted : nullptr;
    if (!entry->piece) {
      delta.add.push_back(entry->segment->Entry());
      if (state.insertion_order) {
        delta.positions.push_back(entry->first);
      }
      if (deleted || entry->patches) {
        auto& changes = delta.segments.emplace_back(
          SegmentDelta{.segment = entry->Id(), .deleted = deleted});
        if (entry->patches) {
          changes.patches.assign(entry->patches->Fields().begin(),
                                 entry->patches->Fields().end());
        }
      }
      continue;
    }
    if (deleted) {
      delta.pieces.push_back({.segment = entry->first, .deleted = deleted});
    }
    auto& rows = delta.rows.emplace_back(LoggedRows{.first = entry->first});
    std::vector<const irs::ColumnReader*> readers;
    std::vector<duckdb::LogicalType> types;
    for (const auto* column : entry->View().Columns()) {
      if (stored.contains(column->Id())) {
        readers.push_back(column);
        rows.columns.push_back(column->Id());
        types.push_back(column->Type());
      }
    }
    const uint32_t docs = entry->Docs();
    rows.chunks = (docs + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
    rows.scan = [entry, readers = std::move(readers),
                 types = std::move(types)](ChunkVisit visit) {
      irs::ReadContext ctx{entry->segment->Reader()};
      std::vector<irs::ColumnReader::ScanState> scans;
      scans.reserve(readers.size());
      for (const auto* reader : readers) {
        scans.push_back(reader->InitScan(ctx));
      }
      duckdb::DataChunk chunk;
      chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
      for (uint32_t first = 0; first < entry->Docs();) {
        const auto count =
          std::min<uint32_t>(entry->Docs() - first, STANDARD_VECTOR_SIZE);
        chunk.Reset();
        for (size_t i = 0; i < readers.size(); ++i) {
          readers[i]->Scan(scans[i], chunk.data[i], count);
        }
        chunk.SetChildCardinality(count);
        visit(chunk);
        first += count;
      }
    };
  }
  PackDelta(delta, irs::compression::kFrameBytes, parallel);
  delta.manifest = state.manifest;
  return catalog::SearchRecord(_db_id, _id, delta);
}

void Store::ApplyOptions(const catalog::InvertedIndexSettings& options) {
  SetTasksSettings(options);
  _segment_memory_max = options.segment_memory_max;
  _segment_docs_max = options.segment_docs_max;
}

void Store::StartTasks() {
  if (!_writes || _read_only) {
    return;
  }
#ifdef SDB_DEV
  const bool already = _tasks_started.exchange(true);
  SDB_ASSERT(!already, "Store::StartTasks called twice for store ", _id);
#endif
  _released->OnRelease([weak = weak_from_this()]() noexcept {
    if (const auto store = weak.lock()) {
      store->RequestCleanup();
    }
  });
  GetSearchEngine().StartTasks(shared_from_this());
}

ResultWithTime Store::CleanupUnsafe() {
  const auto begin = std::chrono::steady_clock::now();
  if (_versions) {
    auto& transactions = catalog::Transactions::Get();
    const auto oldest = transactions.RefreshOldest();
    if (!_read_only && Collectable(oldest)) {
      CommitUnlogged([&](Tick tick) { Collect(tick, oldest); });
    }
    const auto running = transactions.RunningSnapshots();
    const auto* own = FindSnapshots(running.stores, _id);
    PruneVersions(own ? std::span<const Tick>{own->running} : running.snapshots,
                  running.published);
    transactions.AdvanceEpoch();
    if (FreeVersions()) {
      transactions.GarbageQueued();
    }
  }
  auto result = RemoveReleased();
  SDB_PARK_ONCE_ON_FAILURE("search_cleanup_after_remove");
  const auto time_ms = MillisSince(begin);
  _maintenance.RecordCleanup(result, time_ms);
  return {std::move(result), time_ms};
}

absl::Status Store::RemoveReleased() {
  try {
    if (_on_disk && _read_only) {
      _released->Take();
      return absl::OkStatus();
    }
    duckdb::TaskScheduler::BlockingScope blocking;
    RemoveUnpinned(_root, *_released);
  } catch (const std::exception& e) {
    return absl::InternalError(
      absl::StrCat("caught exception while cleaning up ", _id, ": ",
                   duckdb::ErrorData{e}.RawMessage()));
  }
  return absl::OkStatus();
}

void Store::RequestCleanup() noexcept {
  RunCoalesced(&Store::_cleanup_requests, &DoCleanup, "cleaning up its files");
}

std::shared_ptr<Store::Merge> Store::Claim(
  const irs::CompactionPolicy& policy, irs::MergeProgress progress,
  std::shared_ptr<const irs::IndexFieldOptions> field_options,
  const irs::Workers& workers) {
  return std::make_shared<Merge>(shared_from_this(), policy,
                                 std::move(progress), std::move(field_options),
                                 workers);
}

ResultWithTime Store::CompactUnsafe(
  const irs::CompactionPolicy& policy, const irs::MergeProgress& progress,
  bool& empty_compaction,
  std::shared_ptr<const irs::IndexFieldOptions> field_options,
  const irs::Workers& workers, const MergeWorkers& merge) {
  MergeOutcome outcome;
  absl::Notification finished;
  Merge::Submit(Claim(policy, progress, std::move(field_options), workers),
                merge, [&](const MergeOutcome& result) {
                  outcome = result;
                  finished.Notify();
                });
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    finished.WaitForNotification();
  }
  empty_compaction = !outcome.merged;
  return {std::move(outcome.status), outcome.time_ms};
}

Store::Merge::Merge(std::shared_ptr<Store> owner,
                    const irs::CompactionPolicy& policy,
                    irs::MergeProgress progress,
                    std::shared_ptr<const irs::IndexFieldOptions> field_options,
                    const irs::Workers& workers)
  : _store{std::move(owner)},
    _counted{*_store},
    _field_options{std::move(field_options)},
    _progress{std::move(progress)},
    _workers{workers},
    _begin{std::chrono::steady_clock::now()},
    _merger{_store->_writes,
            _store->MergeOptions(_field_options.get(), /*to_disk=*/true)} {
  if (!_entered) {
    return;
  }
  auto& store = *_store;
  SDB_PARK_ONCE_ON_FAILURE("search_compaction_before_selection");
  if (store.IsSearchTable() && !store.IsCurrentConfig(_field_options.get())) {
    return;
  }
  try {
    _cold = store.ColdView();
    const auto select = [&](const irs::CompactionPolicy& chosen) {
      return store._claims.Select(chosen, _cold->Segments(),
                                  store._sort.empty()
                                    ? std::numeric_limits<size_t>::max()
                                    : SortedMergeInputsMax());
    };
    _claim = _cold->insertion_order ? select(AmongNeighbours(policy, *_cold))
                                    : select(policy);
    if (_claim.Empty()) {
      return;
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_irs_compaction_registered");
    _views.reserve(_claim.Segments().size());
    _entries.reserve(_claim.Segments().size());
    for (const auto* segment : _claim.Segments()) {
      _views.push_back(*segment);
      _entries.push_back(_cold->entries[segment - _cold->Segments().data()]);
    }
    _id = irs::NextSegmentId(*catalog::SegmentIds());
    _merger.Reset(_views);
  } catch (const std::exception& e) {
    _claim = {};
    _error = absl::InternalError(
      absl::StrCat("compaction of table ", store._id,
                   " failed: ", duckdb::ErrorData{e}.RawMessage()));
    return;
  }
  _active.emplace(metrics::Gauge::CompactionActive);
}

void Store::Merge::Submit(std::shared_ptr<Merge> merge,
                          const MergeWorkers& workers, MergeDone done) {
  SDB_ASSERT(done);
  auto& self = *merge;
  self._done = std::move(done);
  if (self.Empty()) {
    End(std::move(merge));
    return;
  }
  try {
    self._lease.emplace(GetSearchEngine().Merges(), workers);
    self._running = self._merger.Start(
      **self._lease, self._id, [&self] { return self.Progress(); },
      &self._workers);
  } catch (const std::exception& e) {
    self._error = absl::InternalError(
      absl::StrCat("compaction of table ", self._store->_id,
                   " failed: ", duckdb::ErrorData{e}.RawMessage()));
    End(std::move(merge));
    return;
  }
  self._running->OnFinished([merge = std::move(merge)]() mutable noexcept {
    irs::Runtime::Get()
      .Run([merge = std::move(merge)]() mutable { End(std::move(merge)); })
      .Detach();
  });
}

void Store::Merge::End(std::shared_ptr<Merge> merge) {
  const auto outcome = merge->Commit();
  auto done = std::move(merge->_done);
  merge.reset();
  done(outcome);
}

bool Store::Merge::Progress() {
  return !GetSearchEngine().IsStopping() && _progress();
}

MergeOutcome Store::Merge::Commit() {
  auto& store = *_store;
  MergeOutcome outcome;
  if (_running) {
    SDB_ASSERT(_error.ok());
    try {
      if (auto written = _running->Finish()) {
        SDB_ASSERT(written->segment);
        irs::SyncSegments({&*written, 1});
        SDB_PARK_ONCE_ON_FAILURE("pause_search_compact_before_publish");
        auto maps =
          MergeMaps(_entries, _views, _merger, _id, !store._sort.empty());
        store.SyncSegments();
        std::vector<std::shared_ptr<StoreEntry>> added;
        added.push_back(store.SegmentEntry(std::move(*written)));
        store.CommitReplace(Ids(_entries), Folded(_entries), std::move(added),
                            std::move(maps), 0, /*logged=*/true);
        outcome.merged = true;
      }
    } catch (const std::exception& e) {
      _error = absl::InternalError(
        absl::StrCat("compaction of table ", store._id,
                     " failed: ", duckdb::ErrorData{e}.RawMessage()));
    }
  }
  outcome.status = std::move(_error);
  outcome.time_ms = MillisSince(_begin);
  store._maintenance.RecordCompaction(outcome.status, !outcome.merged,
                                      outcome.time_ms);
  if (outcome.merged) {
    store.RequestCleanup();
  }
  return outcome;
}

std::shared_ptr<const irs::IndexFieldOptions> Store::CompactionOptions() {
  if (IsSearchTable()) {
    return CompactionConfig();
  }
  // Cloned for this merge: the merge encodes against what it took for its
  // whole length, and an ALTER writes a new configuration rather than mutating
  // this one, while a DROP destroys the bound index but not this clone.
  auto& db = irs::Runtime::Get().Db();
  for (auto& attached : duckdb::DatabaseManager::Get(db).GetDatabases()) {
    if (attached->oid != _db_id) {
      continue;
    }
    const catalog::CommittedView view;
    const auto entry =
      attached->GetCatalog()
        .Cast<catalog::SereneDBCatalog>()
        .FindIn<catalog::InvertedIndexEntry>(view.Transaction(db), _id);
    return entry ? entry->Config() : nullptr;
  }
  return nullptr;
}

absl::Status Store::VacuumCompact(duckdb::ClientContext& context,
                                  uint32_t target_segments) {
  const irs::MergeWriter::FlushProgress progress = [&context] {
    SDB_IF_FAILURE("slow_vacuum_merge") {
      absl::SleepFor(absl::Milliseconds(100));
    }
    return !context.InterruptPending();
  };
  const auto target = std::max<uint32_t>(1, target_segments);
  WriteOut();
  const auto merge = MergeWorkersOf(context);
  const auto workers = GetSearchEngine().BackgroundWorkers(merge.threads);
  const auto inputs_max =
    _sort.empty() ? std::numeric_limits<size_t>::max() : SortedMergeInputsMax();
  for (size_t pass = 0; pass < 8; ++pass) {
    std::vector<std::vector<uint64_t>> groups;
    {
      const auto snapshot = ColdView();
      const auto segments = snapshot->Segments();
      if (segments.size() <= target) {
        break;
      }
      for (auto& bucket : MergeBuckets(*snapshot, target)) {
        const auto parts = 1 + (bucket.size() - 1) / inputs_max;
        if (parts == 1) {
          groups.push_back(std::move(bucket));
          continue;
        }
        for (size_t part = 0; part < parts; ++part) {
          groups.emplace_back(
            bucket.begin() + bucket.size() * part / parts,
            bucket.begin() + bucket.size() * (part + 1) / parts);
        }
      }
    }
    std::vector<GroupCompaction> results(groups.size());
    irs::ParallelFor(irs::QueryWorkers(context), groups.size(), [&](size_t g) {
      results[g] = CompactGroup(groups[g], progress, workers, merge);
    });
    absl::Status status;
    bool merged = false;
    bool contended = false;
    for (const auto& result : results) {
      status.Update(result.status);
      merged = merged || result.merged || result.contended;
      contended = contended || result.contended;
    }
    context.InterruptCheck();
    if (contended) {
      AwaitMerges(context);
    }
    if (!status.ok()) {
      return status;
    }
    if (!merged) {
      break;
    }
  }
  return CleanupUnsafe().res;
}

void Store::AwaitStorage() const {
  catalog::Transactions::Get().AwaitPublished(
    _storage_tick.load(std::memory_order_acquire));
}

Store::GroupCompaction Store::CompactGroup(std::span<const uint64_t> ids,
                                           const irs::MergeProgress& progress,
                                           const irs::Workers& workers,
                                           const MergeWorkers& merge) {
  GroupCompaction result;
  const irs::CompactionPolicy group =
    [ids, &result](irs::Compaction& candidates,
                   std::span<const irs::SegmentView> segments,
                   const irs::CompactingSegments& busy) {
      for (const auto& segment : segments) {
        const auto id = segment.Id();
        if (!absl::c_linear_search(ids, id)) {
          continue;
        }
        if (busy.contains(id)) {
          result.contended = true;
        } else {
          candidates.push_back(&segment);
        }
      }
    };
  bool empty = false;
  result.status =
    CompactUnsafe(group, progress, empty, CompactionOptions(), workers, merge)
      .res;
  result.merged = !empty;
  return result;
}

void Store::AwaitMerges(duckdb::ClientContext& context) {
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  context.Await([this] { return _merges.load() == 0; });
}

CompactionClaims::FloorGuard Store::ArmCompactionFloor(
  duckdb::ClientContext& context) {
  auto floor = _claims.ClaimFloor();
  if (floor.Arm(*catalog::SegmentIds())) {
    return floor;
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_search_backfill_floor_retry");
  {
    absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
    context.Await([this] { return !_claims.Compacting(); });
  }
  [[maybe_unused]] const bool armed = floor.Arm(*catalog::SegmentIds());
  SDB_ASSERT(armed);
  return floor;
}

StoreStats Store::GetStats() const {
  auto stats = VersionStats();
  _maintenance.Fill(stats);
  return stats;
}

std::shared_ptr<const StoreVersion> Store::ReplaceSegments(
  std::span<const irs::SegmentView* const> replaced,
  std::vector<SegmentReplacement> replacements) {
  SDB_ASSERT(_versions);
  std::vector<uint64_t> ids;
  std::vector<std::span<const irs::FieldPatch>> folded;
  ids.reserve(replaced.size());
  folded.reserve(replaced.size());
  for (const auto* segment : replaced) {
    ids.push_back(segment->Id());
    folded.push_back(segment->Patches() ? segment->Patches()->Fields()
                                        : std::span<const irs::FieldPatch>{});
  }
  std::vector<std::shared_ptr<StoreEntry>> added;
  std::vector<irs::DocMap> maps;
  SDB_IF_FAILURE("search_replacement_swap_fails") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  added.reserve(replacements.size());
  for (auto& [written, absorbed] : replacements) {
    SDB_ASSERT(written.segment);
    const auto target = written.segment->Id();
    irs::containers::ReserveMore(maps, absorbed.size());
    for (auto& map : absorbed) {
      map.target = target;
      maps.push_back(std::move(map));
    }
    added.push_back(SegmentEntry(std::move(written)));
  }
  SyncSegments();
  auto published = CommitReplace(ids, folded, std::move(added), std::move(maps),
                                 0, /*logged=*/true);
  Rewritten(published->tick);
  return published;
}

StoreReplay* Store::Replay() {
  EnsureOpen();
  return _versions ? &_replay : nullptr;
}

void Store::CollectFiles(
  irs::containers::FlatHashSet<std::string>& files) const {
  if (OwnsFiles() && _versions) {
    VisitSegmentFiles(*HeadState(),
                      [&](std::string file) { files.insert(std::move(file)); });
  }
}

void Store::ScheduleRecovery(duckdb::ClientContext& context,
                             duckdb::TaskExecutor& replays) {
  EnsureOpen();
  if (!_versions) {
    return;
  }
  irs::ReserveSegmentId(*catalog::SegmentIds(), _replay.Top());
  for (auto& [_, segment] : _replay.Segments()) {
    segment.opened = OpenSegment(segment.logged);
  }
  for (auto& piece : _replay.Cut()) {
    replays.ScheduleTask(
      std::make_unique<RecoveryTask>(replays, [this, &context, &piece] {
        piece.written = ReplayPiece(context, _replay.Chunks(piece));
      }));
  }
}

irs::WrittenSegment Store::ReplayPiece(
  duckdb::ClientContext& context, std::span<const StoreReplay::Chunk> chunks) {
  auto piece = StartPiece();
  uint64_t rows = 0;
  {
    const auto sink = connector::MakeSearchTableInsertSink(
                        piece.session, *this, _replay.RowsCatalog(), context)
                        .sink;
    for (const auto& chunk : chunks) {
      connector::WriteChunkToSearchSink(*sink, *chunk.rows, *chunk.columns, _id,
                                        context);
      rows += chunk.rows->size();
    }
  }
  const uint64_t docs =
    piece.session.Writer() ? piece.session.Writer()->Docs() : 0;
  SDB_ENSURE(docs == rows, "table ", _id, ": ", rows,
             " rows of its WAL indexed into ", docs, " documents");
  return piece.session.Seal();
}

bool Store::FinishReplay() {
  EnsureOpen();
  if (!_versions) {
    return false;
  }
  const bool replayed = _replay.Replayed();
  const auto memory_end = _replay.MemoryEnd();
  const bool insertion_order = _replay.InsertionOrder();
  auto manifest = _replay.Manifest();
  Recover(std::move(_replay).Entries(*this), memory_end, insertion_order,
          std::move(manifest));
  _replay = StoreReplay{};
  return replayed;
}

std::shared_ptr<const StoreVersion> Store::PreloadState() const {
  return _versions && !_remote && _on_disk ? State() : nullptr;
}

}  // namespace sdb::search
