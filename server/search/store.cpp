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
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/main/database_file_opener.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/storage/block_manager.hpp>
#include <duckdb/storage/storage_manager.hpp>
#include <duckdb/transaction/duck_transaction_manager.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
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
#include "runtime/runtime.h"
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

bool RemoveRegistered(const std::string& root, irs::SegmentRegistry& registry) {
  auto segments = registry.Take();
  if (segments.empty()) {
    return true;
  }
  auto& fs = catalog::StorageFileSystem();
  const auto files = UnpinnedFiles(root, segments);
  SDB_IF_FAILURE("pause_removal_midway") {
    if (!files.empty()) {
      fs.RemoveFile(fs.JoinPath(root, *absl::c_min_element(files)));
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_removal_midway");
  }
  bool removed = true;
  SDB_IF_FAILURE("storage_removal_fails") { removed = false; }
  if (removed && irs::RemoveIndexFiles(fs, root, files)) {
    return true;
  }
  registry.Return(std::move(segments));
  return false;
}

void ScheduleRemoval(const std::string& root,
                     const std::weak_ptr<irs::SegmentRegistry>& weak,
                     const std::shared_ptr<std::atomic_bool>& scheduled) {
  if (scheduled->exchange(true)) {
    return;
  }
  catalog::BeginStorageWork();
  catalog::RemoveStorage(root, [root, weak, scheduled] {
    scheduled->store(false);
    const auto registry = weak.lock();
    return !registry || RemoveRegistered(root, *registry);
  });
}

struct Registries {
  absl::Mutex mutex;
  irs::containers::FlatHashMap<std::string, std::weak_ptr<irs::SegmentRegistry>>
    roots ABSL_GUARDED_BY(mutex);
};

std::shared_ptr<irs::SegmentRegistry> RegistryOf(const std::string& root) {
  static Registries gRegistries;
  absl::MutexLock lock{&gRegistries.mutex};
  auto& weak = gRegistries.roots[root];
  if (auto registry = weak.lock()) {
    return registry;
  }
  auto registry = std::make_shared<irs::SegmentRegistry>();
  registry->OnRelease(
    [root, weak = std::weak_ptr{registry},
     scheduled = std::make_shared<std::atomic_bool>(false)]() noexcept {
      ScheduleRemoval(root, weak, scheduled);
    });
  weak = registry;
  absl::erase_if(gRegistries.roots,
                 [](const auto& entry) { return entry.second.expired(); });
  return registry;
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
  uint64_t target) {
  std::vector<irs::DocMap> maps;
  maps.reserve(views.size());
  for (size_t i = 0; i != views.size(); ++i) {
    maps.push_back({
      .source = views[i].Id(),
      .target = target,
      .mask = views[i].Deleted() ? entries[i]->deleted : nullptr,
      .rank_end = views[i].LiveDocs(),
      .base = merger.Base(i),
    });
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

}  // namespace

irs::SegmentWriterOptions Store::MergeOptions(
  const irs::IndexFieldOptions* options) const {
  return {.scorer = _topk_scorer.get(), .field_options = options};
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
             const duckdb::ColumnList& columns)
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
    _segment_memory_max{options.segment_memory_max} {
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
    _released->Drop([root = _root, registry = _registry](
                      std::vector<irs::ReleasedSegment>) noexcept {
      catalog::RemoveStorage(
        root, [root, registry] { return RemoveRegistered(root, *registry); });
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
  SDB_ASSERT(_registry);
  RemoveRegistered(_root, *_registry);
  _released->Close();
  return _registry->Empty();
}

void Store::Open() {
  auto& db = irs::DuckDBEngine::Instance().instance();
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
  if (OwnsFiles()) {
    _registry = RegistryOf(_root);
  }
  _segments = std::make_shared<const irs::SegmentDirectory>(
    db, fs, _root, detached ? nullptr : _released, hnsw, !OwnsFiles(),
    _registry);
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
  return _on_disk && !catalog::StorageFileSystem().DirectoryExists(_path);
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
  if (!_versions) {
    return false;
  }
  MaterializePending();
  if (!Unsettled()) {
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
    duckdb::vector<std::string> paths;
    for (const auto& name : irs::SegmentFileNames(files)) {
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
    limits.docs = std::min<irs::doc_id_t>(docs, irs::doc_limits::kMaxDocs);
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
          {.scorer = _topk_scorer.get(), .workers = &BuildWorkers()},
          *catalog::SegmentIds(),
          Limits()};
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
  auto& runtime = Runtime::Get();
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
    {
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
      if (pieces >= dirty) {
        WriteOutLocked();
        continue;
      }
    }
    const auto dirty = DirtyBytes();
    if (!RewriteDirtiest() || DirtyBytes() >= dirty) {
      return;
    }
  }
}

bool Store::RewriteDirtiest() {
  if (!_versions || OwnerDropped()) {
    return false;
  }
  MaterializePending();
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
  const auto options = CompactionOptions();
  if (most == 0 || !options) {
    return false;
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
  bool empty = false;
  const auto folded = CompactUnsafe(
    fold, [] { return true; }, empty, options.get(), BuildWorkers());
  return folded.res.ok() && !empty;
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
  irs::MergeWriter merger{_pieces, MergeOptions(field_options.get())};
  merger.Reset(views);
  irs::WrittenSegment written;
  if (docs < field_options->row_group_size) {
    written = merger.FlushPiece(id);
  } else {
    written = merger.Flush(id, [] { return true; }, &BuildWorkers());
    if (written.segment) {
      irs::RemoveIndexFiles(catalog::StorageFileSystem(), _pieces->Root(),
                            irs::SegmentFileNames(written.segment->Files()));
    }
  }
  if (!written.segment) {
    return false;
  }
  auto maps = MergeMaps(pieces, views, merger, id);
  std::vector<std::shared_ptr<StoreEntry>> added;
  added.push_back(PieceEntry(std::move(written), pieces.front()->first));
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
  std::optional<Replacement> prepared;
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

std::shared_ptr<Lineage> Store::ForkLineage() {
  absl::MutexLock lock{&_state_mutex};
  if (!_lineage) {
    _lineage = std::make_shared<Lineage>();
  }
  return _lineage;
}

void Store::SetOrigin(std::shared_ptr<PendingVersion> origin) {
  absl::MutexLock lock{&_state_mutex};
  SDB_ASSERT(!_origin);
  _origin = std::move(origin);
  CountPieces(*Head().state);
}

uint64_t Store::FrozenMemory() const {
  absl::MutexLock lock{&_state_mutex};
  return FrozenMemoryLocked();
}

uint64_t Store::FrozenMemoryLocked() const {
  const uint64_t frozen = _origin ? _origin->Boundary() : 0;
  return _lineage ? std::max(frozen, _lineage->FrozenMemory()) : frozen;
}

void Store::RequestMaterialize() noexcept {
  SDB_IF_FAILURE("search_materialize_deferred") { return; }
  RunCoalesced(
    &Store::_materialize_requests,
    [](Store& store) { store.MaterializePending(); },
    "rewriting the segments its copies share");
}

void Store::MaterializePending() {
  std::shared_ptr<PendingVersion> origin;
  std::shared_ptr<Lineage> lineage;
  {
    absl::MutexLock lock{&_state_mutex};
    origin = _origin;
    lineage = _lineage;
  }
  if (origin) {
    MaterializeUpTo(origin);
  }
  if (!lineage) {
    return;
  }
  for (const auto& weak : lineage->Versions()) {
    if (const auto version = weak.lock(); version && !version->Committed()) {
      version->Materialize();
    }
  }
}

VersionOutput Store::WriteOutput(
  std::span<const std::shared_ptr<const StoreEntry>> entries,
  const irs::IndexFieldOptions* options, bool pieces) const {
  VersionOutput output{.inputs = Ids(entries), .pieces = pieces};
  output.folded.reserve(entries.size());
  for (const auto& entry : entries) {
    auto& fields = output.folded.emplace_back();
    if (entry->patches) {
      fields.assign(entry->patches->Fields().begin(),
                    entry->patches->Fields().end());
    }
  }
  const auto views = PieceView(entries, /*keep_deleted=*/false);
  const auto id = irs::NextSegmentId(*catalog::SegmentIds());
  irs::MergeWriter merger{_writes, MergeOptions(options)};
  merger.Reset(views);
  auto written = merger.Flush(id, [] { return true; }, &BuildWorkers());
  if (written.segment) {
    irs::SyncSegments({&written, 1});
    output.maps = MergeMaps(entries, views, merger, id);
    output.segment = std::move(written.segment);
  }
  return output;
}

std::optional<Replacement> Store::PrepareAdoption(
  const VersionOutputs& version, const irs::IndexFieldOptions* own) const {
  if (own && !IsCurrentConfig(own)) {
    return std::nullopt;
  }
  absl::MutexLock lock{&_state_mutex};
  return search::PrepareAdoption(
    *Head().state, version,
    [&](uint64_t id) { return !own || !_claims.Claimed(id); },
    [&](const std::shared_ptr<const irs::Segment>& segment) {
      auto entry = std::make_shared<StoreEntry>();
      entry->segment = std::make_shared<const irs::Segment>(
        _segments, segment->Docs(), segment->Files());
      entry->inherited = !own;
      return entry;
    },
    catalog::Transactions::Get().RefreshOldest());
}

void Store::Adopt(Tick tick, std::optional<Replacement>&& adoption,
                  const PendingVersion& version) {
  std::shared_ptr<PendingVersion> served;
  {
    absl::MutexLock lock{&_state_mutex};
    if (_origin.get() == &version) {
      served = std::move(_origin);
    }
    if (adoption) {
      auto next = std::make_shared<StoreVersion>(*Head().state);
      ApplyReplacement(*next, tick, std::move(*adoption));
      Publish(std::move(next), tick, tick);
    } else if (served) {
      CountPieces(*Head().state);
    }
  }
  if (adoption) {
    _storage_tick.store(tick, std::memory_order_release);
    QueueReleaseCleanup(shared_from_this(), tick);
  }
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
  MaterializePending();
  auto memory = InMemory();
  auto& pieces = memory.pieces;
  if (pieces.empty()) {
    return false;
  }
  bool rest = false;
  uint64_t docs = 0;
  for (size_t i = 0; i < pieces.size(); ++i) {
    docs += pieces[i]->Docs();
    if (docs > irs::doc_limits::kMaxDocs) {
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
  irs::MergeWriter merger{_writes, MergeOptions(field_options.get())};
  merger.Reset(views);
  auto written = merger.Flush(id, [] { return true; }, &BuildWorkers());
  SDB_IF_FAILURE("search_cleanup_during_write_out") { RemoveReleasedFiles(); }
  SDB_PARK_ONCE_ON_FAILURE("pause_search_write_out");
  std::vector<std::shared_ptr<StoreEntry>> added;
  std::vector<irs::DocMap> maps;
  if (written.segment) {
    irs::SyncSegments({&written, 1});
    maps = MergeMaps(pieces, views, merger, id);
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

StoreDelta Store::CarryDelta(const StoreVersion& state,
                             irs::Parallel parallel) const {
  auto delta = *DiffStates(nullptr, state, TableColumnIds());
  for (auto& added : delta.add) {
    added.inherited = true;
  }
  PackDelta(delta, irs::compression::kFrameBytes, parallel);
  return delta;
}

std::optional<std::vector<StoreDelta>> Store::SnapshotDeltas(
  const StoreVersion* base, std::span<const PendingVersion* const> versions,
  const StoreVersion& state) const {
  const auto stored = TableColumnIds();
  std::vector<StoreDelta> deltas;
  deltas.reserve(versions.size() + 1);
  const auto* prev = base;
  for (size_t v = 0; v != versions.size(); ++v) {
    const auto& forked = *versions[v]->Forked();
    auto delta = DiffStates(prev, forked, stored);
    if (!delta) {
      return std::nullopt;
    }
    delta->version = v + 1;
    deltas.push_back(std::move(*delta));
    prev = &forked;
  }
  auto last = DiffStates(prev, state, stored);
  if (!last) {
    return std::nullopt;
  }
  last->manifest = state.manifest;
  deltas.push_back(std::move(*last));
  return deltas;
}

std::shared_ptr<PendingVersion> Store::Origin() const {
  absl::MutexLock lock{&_state_mutex};
  return _origin;
}

irs::CompactingSegments Store::InheritedSegments() const {
  irs::CompactingSegments inherited;
  if (!_versions) {
    return inherited;
  }
  for (const auto& entry : State()->entries) {
    if (entry->inherited && !entry->piece) {
      inherited.insert(entry->Id());
    }
  }
  return inherited;
}

namespace {

const irs::DocumentMask* LiveMask(
  const std::shared_ptr<const irs::DocumentMask>& mask) noexcept {
  return mask && !mask->Empty() ? mask.get() : nullptr;
}

std::span<const irs::FieldPatch> FieldsOf(const StoreEntry& entry) noexcept {
  return entry.patches ? entry.patches->Fields()
                       : std::span<const irs::FieldPatch>{};
}

SegmentDelta WholeEntry(const StoreEntry& entry, uint64_t key) {
  const auto fields = FieldsOf(entry);
  return {
    .segment = key,
    .deleted = LiveMask(entry.deleted) ? entry.deleted : nullptr,
    .patches = {fields.begin(), fields.end()},
  };
}

std::optional<SegmentDelta> DiffEntry(const StoreEntry& before,
                                      const StoreEntry& after, uint64_t key) {
  SegmentDelta changes{.segment = key};
  const auto* was = LiveMask(before.deleted);
  const auto* now = LiveMask(after.deleted);
  if (was != now) {
    if (!now) {
      return std::nullopt;
    }
    if (!was) {
      changes.deleted = after.deleted;
    } else {
      if (now->AndCount(*was) != was->Count()) {
        return std::nullopt;
      }
      irs::DocumentMaskBuilder added{*now};
      added.Subtract(*was);
      if (!added.Empty()) {
        changes.deleted = std::make_shared<const irs::DocumentMask>(
          std::move(added).Finish(irs::DocumentMaskBuilder::kCanonical));
      }
    }
  }
  const auto old_fields = FieldsOf(before);
  const auto new_fields = FieldsOf(after);
  const auto find = [](std::span<const irs::FieldPatch> fields,
                       irs::field_id field) -> const irs::ColumnPatch* {
    const auto it = absl::c_find_if(fields, [&](const irs::FieldPatch& patch) {
      return patch.field == field;
    });
    return it == fields.end() ? nullptr : it->patch.get();
  };
  for (const auto& patch : old_fields) {
    if (!find(new_fields, patch.field)) {
      return std::nullopt;
    }
  }
  for (const auto& [field, patch] : new_fields) {
    const auto* since = find(old_fields, field);
    if (since == patch.get()) {
      continue;
    }
    if (!since) {
      changes.patches.push_back({.field = field, .patch = patch});
      continue;
    }
    const auto entries = patch->EntriesSince(since);
    if (entries.rows.empty()) {
      continue;
    }
    irs::ColumnPatch::Builder builder{patch->Type()};
    builder.Add(entries.rows, entries.values);
    changes.patches.push_back(
      {.field = field, .patch = std::move(builder).Finish()});
  }
  return changes;
}

bool Unchanged(const SegmentDelta& delta) noexcept {
  return !delta.deleted && delta.patches.empty();
}

void AddPieceRows(StoreDelta& delta, std::shared_ptr<const StoreEntry> entry,
                  const irs::containers::FlatHashSet<irs::field_id>& stored) {
  if (LiveMask(entry->deleted)) {
    delta.pieces.push_back(
      {.segment = entry->first, .deleted = entry->deleted});
  }
  auto& rows = delta.rows.emplace_back(LoggedRows{.first = entry->first});
  std::vector<const irs::ColumnReader*> readers;
  duckdb::vector<duckdb::LogicalType> types;
  for (const auto* column : entry->View().Columns()) {
    if (stored.contains(column->Id())) {
      readers.push_back(column);
      rows.columns.push_back(column->Id());
      types.push_back(column->Type());
    }
  }
  rows.chunks =
    (uint64_t{entry->Docs()} + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  rows.scan = [entry = std::move(entry), readers = std::move(readers),
               types = std::move(types)](ChunkVisit visit) {
    irs::ReadContext ctx{entry->segment->Columns()};
    std::vector<irs::ColumnReader::ScanState> scans;
    scans.reserve(readers.size());
    for (const auto* reader : readers) {
      scans.push_back(reader->InitScan(ctx));
    }
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    for (irs::doc_id_t first = 0; first < entry->Docs();) {
      const auto count =
        std::min<irs::doc_id_t>(entry->Docs() - first, STANDARD_VECTOR_SIZE);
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

}  // namespace

std::optional<StoreDelta> DiffStates(
  const StoreVersion* from, const StoreVersion& to,
  const irs::containers::FlatHashSet<irs::field_id>& stored) {
  StoreDelta delta;
  irs::containers::FlatHashMap<uint64_t, const StoreEntry*> segments;
  irs::containers::FlatHashMap<uint64_t, const StoreEntry*> pieces;
  const uint64_t memory_end = from ? from->memory_end : 0;
  if (from) {
    for (const auto& entry : from->entries) {
      (entry->piece ? pieces : segments).emplace(entry->Id(), entry.get());
    }
  }
  auto kept = std::numeric_limits<uint64_t>::max();
  for (const auto& entry : to.entries) {
    if (entry->piece) {
      const auto it = pieces.find(entry->Id());
      if (it == pieces.end()) {
        if (entry->first < memory_end) {
          return std::nullopt;
        }
        AddPieceRows(delta, entry, stored);
        continue;
      }
      const auto* before = it->second;
      pieces.erase(it);
      if (before->first != entry->first) {
        return std::nullopt;
      }
      kept = std::min(kept, entry->first);
      auto changes = DiffEntry(*before, *entry, entry->first);
      if (!changes) {
        return std::nullopt;
      }
      if (!Unchanged(*changes)) {
        delta.pieces.push_back(std::move(*changes));
      }
      continue;
    }
    const auto id = entry->Id();
    if (const auto it = segments.find(id); it != segments.end()) {
      auto changes = DiffEntry(*it->second, *entry, id);
      segments.erase(it);
      if (changes) {
        if (!Unchanged(*changes)) {
          delta.segments.push_back(std::move(*changes));
        }
        continue;
      }
      delta.drop.push_back(id);
    }
    delta.add.push_back({
      .files = entry->segment->Files(),
      .rows = entry->Docs(),
      .inherited = entry->inherited,
    });
    if (auto whole = WholeEntry(*entry, id); !Unchanged(whole)) {
      delta.segments.push_back(std::move(whole));
    }
  }
  for (const auto& [id, entry] : segments) {
    delta.drop.push_back(id);
  }
  for (const auto& [id, entry] : pieces) {
    if (entry->first + entry->Docs() > kept) {
      return std::nullopt;
    }
  }
  if (!pieces.empty()) {
    delta.drop_memory =
      kept == std::numeric_limits<uint64_t>::max() ? memory_end : kept;
  }
  return delta;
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
  bool pending = false;
  {
    absl::MutexLock lock{&_state_mutex};
    pending = static_cast<bool>(_origin);
  }
  if (pending) {
    RequestMaterialize();
  }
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
      transactions.RequestCollect();
    }
  }
  auto result = RemoveReleased();
  SDB_PARK_ONCE_ON_FAILURE("search_cleanup_after_remove");
  const auto time_ms = MillisSince(begin);
  _maintenance.RecordCleanup(result, time_ms);
  return {std::move(result), time_ms};
}

void Store::RemoveReleasedFiles() {
  if (_registry) {
    RemoveRegistered(_root, *_registry);
  } else {
    RemoveUnpinned(_root, *_released);
  }
}

absl::Status Store::RemoveReleased() {
  try {
    if (_on_disk && _read_only) {
      _released->Take();
      return absl::OkStatus();
    }
    duckdb::TaskScheduler::BlockingScope blocking;
    RemoveReleasedFiles();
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

ResultWithTime Store::CompactUnsafe(
  const irs::CompactionPolicy& policy,
  const irs::MergeWriter::FlushProgress& progress, bool& empty_compaction,
  const irs::IndexFieldOptions* field_options, const irs::Workers& workers) {
  empty_compaction = false;
  const auto begin = std::chrono::steady_clock::now();
  auto result = CompactUnsafeImpl(policy, progress, empty_compaction,
                                  field_options, workers);
  const auto time_ms = MillisSince(begin);
  _maintenance.RecordCompaction(result, empty_compaction, time_ms);
  return ResultWithTime{std::move(result), time_ms};
}

absl::Status Store::CompactUnsafeImpl(
  const irs::CompactionPolicy& policy,
  const irs::MergeWriter::FlushProgress& progress, bool& empty_compaction,
  const irs::IndexFieldOptions* field_options, const irs::Workers& workers) {
  empty_compaction = false;
  _merges.fetch_add(1, std::memory_order_relaxed);
  absl::Cleanup counted = [this] {
    _merges.fetch_sub(1, std::memory_order_acq_rel);
    duckdb::ClientContext::Notify();
  };
  SDB_PARK_ONCE_ON_FAILURE("search_compaction_before_selection");
  if (IsSearchTable() && !IsCurrentConfig(field_options)) {
    empty_compaction = true;
    return absl::OkStatus();
  }
  try {
    const std::shared_ptr<const StoreVersion> cold = ColdView();
    auto claim = _claims.Select(policy, cold->Segments());
    if (claim.Empty()) {
      empty_compaction = true;
      return absl::OkStatus();
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_irs_compaction_registered");
    std::vector<irs::SegmentView> views;
    std::vector<std::shared_ptr<const StoreEntry>> entries;
    views.reserve(claim.Segments().size());
    entries.reserve(claim.Segments().size());
    for (const auto* segment : claim.Segments()) {
      views.push_back(*segment);
      entries.push_back(cold->entries[segment - cold->Segments().data()]);
    }
    const auto id = irs::NextSegmentId(*catalog::SegmentIds());
    irs::MergeWriter merger{_writes, MergeOptions(field_options)};
    merger.Reset(views);
    auto written = merger.Flush(id, progress, &workers);
    if (!written.segment) {
      empty_compaction = true;
      return absl::OkStatus();
    }
    irs::SyncSegments({&written, 1});
    SDB_PARK_ONCE_ON_FAILURE("pause_search_compact_before_publish");
    auto maps = MergeMaps(entries, views, merger, id);
    SyncSegments();
    std::vector<std::shared_ptr<StoreEntry>> added;
    added.push_back(SegmentEntry(std::move(written)));
    CommitReplace(Ids(entries), Folded(entries), std::move(added),
                  std::move(maps), 0, /*logged=*/true);
  } catch (const std::exception& e) {
    return absl::InternalError(
      absl::StrCat("compaction of table ", _id,
                   " failed: ", duckdb::ErrorData{e}.RawMessage()));
  }
  return absl::OkStatus();
}

std::shared_ptr<const irs::IndexFieldOptions> Store::CompactionOptions() {
  if (IsSearchTable()) {
    return CompactionConfig();
  }
  // Cloned for this merge: the merge encodes against what it took for its
  // whole length, and an ALTER writes a new configuration rather than mutating
  // this one, while a DROP destroys the bound index but not this clone.
  auto& db = irs::DuckDBEngine::Instance().instance();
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
  const ManualCompactionSlot slot;
  for (size_t pass = 0; pass < 8; ++pass) {
    std::vector<std::vector<uint64_t>> buckets;
    {
      const auto snapshot = ColdView();
      const auto segments = snapshot->Segments();
      if (segments.size() <= target) {
        break;
      }
      buckets.resize(target);
      for (size_t i = 0; i < segments.size(); ++i) {
        buckets[i % target].push_back(segments[i].Id());
      }
    }
    std::vector<GroupCompaction> groups(buckets.size());
    irs::ParallelFor(irs::QueryWorkers(context), buckets.size(), [&](size_t b) {
      groups[b] = CompactGroup(buckets[b], progress, slot.BuildWorkers());
    });
    absl::Status status;
    bool merged = false;
    bool contended = false;
    for (const auto& result : groups) {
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
  auto cleanup = CleanupUnsafe().res;
  catalog::Transactions::Get().AwaitPublished(
    _storage_tick.load(std::memory_order_acquire));
  return cleanup;
}

Store::GroupCompaction Store::CompactGroup(
  std::span<const uint64_t> ids,
  const irs::MergeWriter::FlushProgress& progress,
  const irs::Workers& workers) {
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
  const auto field_options = CompactionOptions();
  result.status =
    CompactUnsafe(group, progress, empty, field_options.get(), workers).res;
  result.merged = !empty;
  return result;
}

void Store::AwaitMerges(duckdb::ClientContext& context) {
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  context.Await([this] { return _merges.load() == 0; });
}

CompactionClaims::FloorGuard Store::ArmCompactionFloor(
  duckdb::ClientContext& context) {
  MaterializePending();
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
  for (auto& [written, absorbed] : replacements) {
    SDB_ASSERT(written.segment);
    const auto target = written.segment->Id();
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
                             duckdb::TaskExecutor& replays,
                             RecoveryShares& shares) {
  EnsureOpen();
  if (!_versions) {
    return;
  }
  irs::ReserveSegmentId(*catalog::SegmentIds(), _replay.Top());
  for (auto& [_, segment] : _replay.Segments()) {
    segment.opened = OpenSegment(segment.logged);
  }
  for (auto& piece : _replay.Cut(shares.cuts)) {
    const auto chunks = _replay.Chunks(piece);
    if (absl::c_any_of(chunks, [](const StoreReplay::Chunk& chunk) {
          return chunk.inherited;
        })) {
      continue;
    }
    SchedulePiece(context, replays, piece);
    shares.pieces.try_emplace(
      chunks.front().rows.get(),
      SharedPiece{.chunks = chunks.size(), .written = piece.written});
  }
}

void Store::ScheduleInherited(duckdb::ClientContext& context,
                              duckdb::TaskExecutor& replays,
                              const RecoveryShares& shares) {
  if (!_versions) {
    return;
  }
  for (auto& piece : _replay.Pieces()) {
    if (piece.written) {
      continue;
    }
    const auto chunks = _replay.Chunks(piece);
    if (const auto it = shares.pieces.find(chunks.front().rows.get());
        it != shares.pieces.end() && it->second.chunks == chunks.size()) {
      piece.written = it->second.written;
      continue;
    }
    SchedulePiece(context, replays, piece);
  }
}

void Store::SchedulePiece(duckdb::ClientContext& context,
                          duckdb::TaskExecutor& replays,
                          StoreReplay::Piece& piece) {
  piece.written = std::make_shared<irs::WrittenSegment>();
  replays.ScheduleTask(
    duckdb::make_uniq<RecoveryTask>(replays, [this, &context, &piece] {
      *piece.written = ReplayPiece(context, _replay.Chunks(piece));
    }));
}

std::shared_ptr<StoreVersion> Store::RecoveredVersion(
  const ReplayVersion& version, const RecoveryShares& shares,
  const irs::containers::FlatHashSet<uint64_t>& held) const {
  auto replay = version.state.Copy(false);
  absl::erase_if(replay.Segments(), [&](const auto& segment) {
    return !held.contains(segment.first);
  });
  for (auto& [_, segment] : replay.Segments()) {
    segment.opened = OpenSegment(segment.logged);
  }
  auto& pieces = replay.Cut(shares.cuts);
  size_t dropped = 0;
  for (size_t i = 0; i < pieces.size(); ++i) {
    const auto chunks = replay.Chunks(pieces[i]);
    const auto it = shares.pieces.find(chunks.front().rows.get());
    if (it != shares.pieces.end() && it->second.chunks == chunks.size()) {
      pieces[i].written = it->second.written;
    } else if (i == dropped) {
      ++dropped;
    } else {
      return nullptr;
    }
  }
  pieces.erase(pieces.begin(), pieces.begin() + dropped);
  auto state = std::make_shared<StoreVersion>();
  state->memory_end = replay.MemoryEnd();
  for (auto& entry : std::move(replay).Entries(*this)) {
    state->entries.push_back(std::move(entry));
  }
  {
    absl::MutexLock lock{&_state_mutex};
    state->config = _config;
  }
  return state;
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
      if (chunk.rows.use_count() == 1) {
        connector::WriteChunkToSearchSink(*sink, *chunk.rows, *chunk.columns,
                                          _id, context);
      } else {
        duckdb::DataChunk copy;
        copy.Initialize(duckdb::Allocator::DefaultAllocator(),
                        chunk.rows->GetTypes(), chunk.rows->size());
        chunk.rows->Copy(copy);
        connector::WriteChunkToSearchSink(*sink, copy, *chunk.columns, _id,
                                          context);
      }
      rows += chunk.rows->size();
    }
  }
  const auto docs = piece.session.Writer() ? piece.session.Writer()->Docs() : 0;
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
  auto manifest = _replay.Manifest();
  Recover(std::move(_replay).Entries(*this), memory_end, std::move(manifest));
  _replay = StoreReplay{};
  return replayed;
}

std::shared_ptr<const StoreVersion> Store::PreloadState() const {
  return _versions && !_remote && _on_disk ? State() : nullptr;
}

}  // namespace sdb::search
