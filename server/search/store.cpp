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
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/async.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <utility>
#include <yaclib/async/wait.hpp>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/future.hpp>

#include "catalog/catalog.h"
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

catalog::CompressionByColumn DeclaredCompression(
  const duckdb::ColumnList& columns) {
  catalog::CompressionByColumn compression;
  for (const auto& column : columns.Logical()) {
    const auto type = irs::codecs::FindCodec(column.CompressionType());
    SDB_ASSERT(type != irs::codecs::kNoCodec);
    if (type != irs::codecs::CodecType::Auto) {
      compression.emplace(
        connector::TableColumnId(column),
        catalog::DeclaredCodec{.type = type,
                               .compression_level = column.CompressionLevel()});
    }
  }
  return compression;
}

irs::containers::FlatHashSet<irs::field_id> TableColumns(
  const duckdb::ColumnList& columns) {
  irs::containers::FlatHashSet<irs::field_id> ids;
  for (const auto& column : columns.Physical()) {
    ids.insert(connector::TableColumnId(column));
  }
  return ids;
}

template<typename Config>
std::vector<Config> WithConfig(std::vector<Config> configs, Config config) {
  const auto it = absl::c_lower_bound(
    configs, config.oid,
    [](const Config& other, duckdb::idx_t oid) { return other.oid < oid; });
  if (it != configs.end() && it->oid == config.oid) {
    *it = std::move(config);
  } else {
    configs.insert(it, std::move(config));
  }
  return configs;
}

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
  for (const auto& unit : state.entries) {
    if (!unit->piece) {
      for (auto& file : irs::SegmentFileNames(irs::FileName(unit->Id()),
                                              unit->segment->Files().kinds)) {
        visit(std::move(file));
      }
    }
  }
}

bool RemoveSegments(const std::string& root,
                    std::span<const irs::ReleasedSegment> segments) {
  auto& fs = catalog::StorageFileSystem();
  std::vector<std::string> files;
  for (const auto& segment : segments) {
    absl::c_move(irs::SegmentFileNames(segment.name, segment.kinds),
                 std::back_inserter(files));
  }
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
  : _id{id},
    _db_id{db_id},
    _directory{std::move(directory)},
    _path{std::move(path)},
    _in_memory{in_memory},
    _read_only{read_only},
    _segment_memory_max{options.segment_memory_max},
    _segment_docs_max{options.segment_docs_max},
    _topk_options{top_k_scorer} {
  SDB_ASSERT(id != 0);
  SetTasksSettings(options);
  if (_topk_options) {
    _topk_scorer = MakeScorer(*_topk_options);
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
  : _id{id},
    _db_id{db_id},
    _directory{std::move(directory)},
    _path{std::move(path)},
    _in_memory{in_memory},
    _read_only{read_only},
    _segment_memory_max{options.segment_memory_max},
    _table_columns{TableColumns(columns)},
    _row_group_size{options.row_group_size},
    _block_size{options.block_size},
    _compression{DeclaredCompression(columns)} {
  if (!options.optimize_top_k.empty()) {
    _topk_options = ParseScorerExpression(nullptr, options.optimize_top_k);
    _topk_scorer = MakeScorer(*_topk_options);
  }
  SetTasksSettings(options);
  RebuildConfig(std::vector<IndexConfig>{}, std::nullopt);
}

Store::~Store() {
  const bool dropped = OwnerDropped() && OwnsFiles();
  const bool tidy = !OwnsFiles() || OwnerDropped() || CloseFiles();
  _table.reset();
  _writes.reset();
  _pieces.reset();
  _segments.reset();
  if (dropped) {
    catalog::BeginStorageWork();
    _released->Drop(
      [root = _root](std::vector<irs::ReleasedSegment> segments) noexcept {
        catalog::RemoveStorage([root, segments = std::move(segments)] {
          return RemoveSegments(root, segments);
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
  if (!_table) {
    return false;
  }
  const auto head = _table->HeadState();
  _table.reset();
  _writes.reset();
  irs::RemoveReleased(catalog::StorageFileSystem(), _root, *_released);
  _released->Close();
  return _released->Empty();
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
  _segments = std::make_shared<const irs::SegmentDirectory>(
    db, fs, _root, detached ? nullptr : _released, !OwnsFiles());
  _writes = detached ? std::make_shared<const irs::SegmentDirectory>(
                         db, fs, fs.JoinPath(memory, "segments"), nullptr, true)
                     : _segments;
  {
    absl::MutexLock lock{&_layout_mutex};
    _table = std::make_unique<Table>(_segments, _layout.published_config);
  }
  if (IsSearchTable()) {
    _pieces = std::make_shared<const irs::SegmentDirectory>(
      db, fs, fs.JoinPath(memory, "pieces"), nullptr, true);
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
  if (_table) {
    _table->Versions().Prune(running, published);
  }
}

bool Store::FreeVersions() {
  return _table && _table->Versions().FreeRetired();
}

std::shared_ptr<const StoreVersion> Store::BuildSnapshot() {
  SDB_ASSERT(_table);
  WriteOut();
  return _table->ColdView();
}

bool Store::Settle() {
  if (!_table || !_table->Unsettled()) {
    return false;
  }
  WriteOut();
  return true;
}

void Store::Pack() {
  SDB_ASSERT(_table);
  auto& fs = catalog::StorageFileSystem();
  const auto state = _table->State();
  std::vector<uint64_t> laid_out;
  for (const auto& unit : state->entries) {
    const auto kinds = unit->segment->Files().kinds;
    if (unit->Piece() || kinds == 0) {
      continue;
    }
    duckdb::vector<std::string> paths;
    for (const auto& name :
         irs::SegmentFileNames(irs::FileName(unit->Id()), kinds)) {
      paths.push_back(fs.JoinPath(_root, name));
    }
    if (fs.OpenBlockFile(paths.front())) {
      fs.Compact(paths);
      laid_out.push_back(unit->Id());
    }
  }
  if (!laid_out.empty()) {
    SDB_PARK_ONCE_ON_FAILURE("pause_pack_before_reopen");
    CommitUnlogged([&](Tick tick) { _table->Reopen(tick, laid_out); });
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
          {.scorer = _topk_scorer.get(), .ann_env = &AnnBuildEnv()},
          *catalog::SegmentIds(),
          Limits()};
}

Store::Piece Store::StartPiece() {
  SDB_ASSERT(_pieces);
  Piece piece{
    .session = {_pieces,
                {.scorer = _topk_scorer.get(), .ann_env = &AnnBuildEnv()},
                *catalog::SegmentIds(),
                Limits()},
    .id = irs::NextSegmentId(*catalog::SegmentIds()),
  };
  piece.session.SetHot(piece.id);
  return piece;
}

void Store::PiecesAdded() noexcept {
  if (_table->PieceBytes() + _table->DirtyBytes() < _segment_memory_max &&
      !_table->HasMergeRun()) {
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
      const auto pieces = _table->PieceBytes();
      const auto dirty = _table->DirtyBytes();
      if (pieces + dirty < _segment_memory_max) {
        const auto run = _table->MergeRun();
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
    const auto dirty = _table->DirtyBytes();
    if (!RewriteDirtiest() || _table->DirtyBytes() >= dirty) {
      return;
    }
  }
}

bool Store::RewriteDirtiest() {
  if (!_table || OwnerDropped()) {
    return false;
  }
  uint64_t target = 0;
  uint64_t most = 0;
  for (const auto& unit : _table->State()->entries) {
    if (unit->piece) {
      continue;
    }
    uint64_t bytes = unit->deleted_bytes;
    if (unit->patches) {
      for (const auto& patch : unit->patches->Fields()) {
        bytes += patch.patch->Bytes();
      }
    }
    if (bytes > most) {
      most = bytes;
      target = unit->Id();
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
  const auto folded = irs::GetBlocking(CompactUnsafeAsync(
    ClaimMaintenance(), fold, [] { return true; }, empty, options.get(),
    &AnnBuildEnv()));
  return folded.res.ok() && !empty;
}

bool Store::MergePiecesLocked(
  std::span<const std::shared_ptr<const StoreEntry>> pieces) {
  const auto field_options = CompactionOptions();
  SDB_ASSERT(field_options);
  const auto views = Table::PieceView(pieces, /*keep_deleted=*/true);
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
    written =
      irs::GetBlocking(merger.Flush(id, [] { return true; }, &AnnBuildEnv()));
    if (written.segment) {
      irs::RemoveIndexFiles(
        catalog::StorageFileSystem(), _pieces->Root(),
        irs::SegmentFileNames(irs::FileName(id),
                              written.segment->Files().kinds));
    }
  }
  if (!written.segment) {
    return false;
  }
  auto maps = MergeMaps(pieces, views, merger, id);
  std::vector<std::shared_ptr<StoreEntry>> added;
  added.push_back(PieceUnit(std::move(written), pieces.front()->first));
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
  std::optional<Table::Replacement> prepared;
  std::shared_ptr<const StoreVersion> published;
  catalog::Transactions::Get().CommitStorage(
    _table->CommitMutex(),
    [&] {
      prepared.emplace(_table->PrepareReplace(
        replaced, folded, std::move(added), std::move(maps), memory_below));
      std::optional<catalog::RecordBuffer> record;
      if (logged && !_in_memory && !OwnerDropped() && !Empty(prepared->delta)) {
        record = catalog::SearchRecord(_db_id, _id, prepared->delta);
      }
      return record;
    },
    [&](Tick tick) {
      published = _table->Replace(tick, std::move(*prepared));
      _storage_tick.store(tick, std::memory_order_release);
      QueueReleaseCleanup(shared_from_this(), tick);
    });
  return published;
}

void Store::CommitUnlogged(absl::FunctionRef<void(Tick)> apply) {
  catalog::Transactions::Get().CommitStorage(
    _table->CommitMutex(),
    [] { return std::optional<catalog::RecordBuffer>{}; },
    [&](Tick tick) {
      apply(tick);
      _storage_tick.store(tick, std::memory_order_release);
    });
}

void Store::WriteOut() {
  if (!_table || !_pieces || OwnerDropped()) {
    return;
  }
  absl::MutexLock lock{&_write_out_mutex};
  while (WriteOutLocked()) {
  }
}

bool Store::WriteOutLocked() {
  auto memory = _table->InMemory();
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
  const auto views = Table::PieceView(pieces, /*keep_deleted=*/false);
  const auto id = irs::NextSegmentId(*catalog::SegmentIds());
  irs::MergeWriter merger{_writes, MergeOptions(field_options.get())};
  merger.Reset(views);
  auto written =
    irs::GetBlocking(merger.Flush(id, [] { return true; }, &AnnBuildEnv()));
  SDB_IF_FAILURE("search_cleanup_during_write_out") {
    irs::RemoveReleased(catalog::StorageFileSystem(), _root, *_released);
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_search_write_out");
  std::vector<std::shared_ptr<StoreEntry>> added;
  std::vector<irs::DocMap> maps;
  if (written.segment) {
    irs::SyncSegments({&written, 1});
    maps = MergeMaps(pieces, views, merger, id);
    added.push_back(_table->SegmentUnit(std::move(written)));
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
  if (!_table || _in_memory) {
    return nullptr;
  }
  const auto& version = _table->VersionAt(snapshot, walks);
  return version.tick <= snapshot ? version.state : nullptr;
}

catalog::RecordBuffer Store::SnapshotRecord(const StoreVersion& state,
                                            irs::Parallel parallel) const {
  irs::containers::FlatHashSet<irs::field_id> stored;
  {
    absl::ReaderMutexLock lock{&_layout_mutex};
    if (_table_columns) {
      stored = *_table_columns;
    }
  }
  TableDelta delta;
  for (const auto& unit : state.entries) {
    const auto deleted =
      unit->deleted && !unit->deleted->Empty() ? unit->deleted : nullptr;
    if (!unit->piece) {
      const auto& files = unit->segment->Files();
      delta.add.push_back({.id = unit->Id(),
                           .kinds = files.kinds,
                           .rows = unit->Docs(),
                           .files = files.sizes});
      if (deleted || unit->patches) {
        auto& changes = delta.segments.emplace_back(
          UnitDelta{.unit = unit->Id(), .deleted = deleted});
        if (unit->patches) {
          changes.patches.assign(unit->patches->Fields().begin(),
                                 unit->patches->Fields().end());
        }
      }
      continue;
    }
    if (deleted) {
      delta.pieces.push_back({.unit = unit->first, .deleted = deleted});
    }
    auto& rows = delta.rows.emplace_back(LoggedRows{.first = unit->first});
    std::vector<const irs::ColumnReader*> readers;
    duckdb::vector<duckdb::LogicalType> types;
    for (const auto* column : unit->View().Columns()) {
      if (stored.contains(column->Id())) {
        readers.push_back(column);
        rows.columns.push_back(column->Id());
        types.push_back(column->Type());
      }
    }
    rows.chunks = (uint64_t{unit->Docs()} + STANDARD_VECTOR_SIZE - 1) /
                  STANDARD_VECTOR_SIZE;
    rows.scan = [unit, readers = std::move(readers),
                 types = std::move(types)](ChunkVisit visit) {
      irs::ReadContext ctx{unit->segment->Columns()};
      std::vector<irs::ColumnReader::ScanState> scans;
      scans.reserve(readers.size());
      for (const auto* reader : readers) {
        scans.push_back(reader->InitScan(ctx));
      }
      duckdb::DataChunk chunk;
      chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
      for (irs::doc_id_t first = 0; first < unit->Docs();) {
        const auto count =
          std::min<irs::doc_id_t>(unit->Docs() - first, STANDARD_VECTOR_SIZE);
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

auto Store::TryClaimReindex() noexcept -> ReindexClaim {
  uint32_t idle = 0;
  if (!_reindex_state.compare_exchange_strong(idle, kReindexing)) {
    return {};
  }
  return ReindexClaim{this};
}

auto Store::ClaimReindex(duckdb::ClientContext& context) -> ReindexClaim {
  _reindex_state.fetch_add(kReindexWaiter);
  absl::Cleanup leave = [this] { _reindex_state.fetch_sub(kReindexWaiter); };
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  context.Await([this] { return !(_reindex_state.load() & kReindexing); });
  [[maybe_unused]] const auto previous = _reindex_state.fetch_or(kReindexing);
  SDB_ASSERT(!(previous & kReindexing));
  return ReindexClaim{this};
}

void Store::ReindexReleaser::operator()(Store* store) const noexcept {
  SDB_ASSERT(store);
  if (store->_reindex_state.fetch_and(~kReindexing) >= kReindexWaiter) {
    duckdb::ClientContext::Notify();
  }
}

ResultWithTime Store::CleanupUnsafe() {
  const auto maintenance = ClaimMaintenance();
  if (!maintenance) {
    return {absl::OkStatus(), 0};
  }
  const auto begin = std::chrono::steady_clock::now();
  if (_table) {
    auto& transactions = catalog::Transactions::Get();
    const auto oldest = transactions.RefreshOldest();
    if (!_read_only && _table->Collectable(oldest)) {
      CommitUnlogged([&](Tick tick) { _table->Collect(tick, oldest); });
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
    irs::RemoveReleased(catalog::StorageFileSystem(), _root, *_released);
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

auto Store::CompactUnsafeAsync(utils::DrainGate::Pass maintenance,
                               const irs::CompactionPolicy& policy,
                               const irs::MergeWriter::FlushProgress& progress,
                               bool& empty_compaction,
                               const irs::IndexFieldOptions* field_options,
                               const irs::AnnBuildEnv* env)
  -> yaclib::Future<ResultWithTime> {
  empty_compaction = false;
  if (!maintenance) {
    co_return ResultWithTime{BackupInProgressError(), 0};
  }
  const irs::MergeWriter::FlushProgress interruptible = [&progress] {
    return !IsBackupActive() && progress();
  };
  const auto begin = std::chrono::steady_clock::now();
  auto result = co_await CompactUnsafeImpl(
    policy, interruptible, empty_compaction, field_options, env);
  const auto time_ms = MillisSince(begin);
  if (result.ok() && empty_compaction && IsBackupActive()) {
    co_return ResultWithTime{BackupInProgressError(), time_ms};
  }
  _maintenance.RecordCompaction(result, empty_compaction, time_ms);
  co_return ResultWithTime{std::move(result), time_ms};
}

auto Store::CompactUnsafeImpl(const irs::CompactionPolicy& policy,
                              const irs::MergeWriter::FlushProgress& progress,
                              bool& empty_compaction,
                              const irs::IndexFieldOptions* field_options,
                              const irs::AnnBuildEnv* env)
  -> yaclib::Future<absl::Status> {
  empty_compaction = false;
  _merges.fetch_add(1, std::memory_order_relaxed);
  absl::Cleanup counted = [this] {
    _merges.fetch_sub(1, std::memory_order_acq_rel);
    duckdb::ClientContext::Notify();
  };
  SDB_PARK_ONCE_ON_FAILURE("search_compaction_before_selection");
  if (IsSearchTable() && !IsCurrentConfig(field_options)) {
    empty_compaction = true;
    co_return absl::OkStatus();
  }
  try {
    const std::shared_ptr<const StoreVersion> cold = _table->ColdView();
    auto claim = _claims.Select(policy, cold->Segments());
    if (claim.Empty()) {
      empty_compaction = true;
      co_return absl::OkStatus();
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
    auto written = co_await merger.Flush(id, progress, env);
    if (!written.segment) {
      empty_compaction = true;
      co_return absl::OkStatus();
    }
    irs::SyncSegments({&written, 1});
    SDB_PARK_ONCE_ON_FAILURE("pause_search_compact_before_publish");
    auto maps = MergeMaps(entries, views, merger, id);
    SyncSegments();
    std::vector<std::shared_ptr<StoreEntry>> added;
    added.push_back(_table->SegmentUnit(std::move(written)));
    CommitReplace(Ids(entries), Folded(entries), std::move(added),
                  std::move(maps), 0, /*logged=*/true);
  } catch (const std::exception& e) {
    co_return absl::InternalError(
      absl::StrCat("compaction of table ", _id,
                   " failed: ", duckdb::ErrorData{e}.RawMessage()));
  }
  co_return absl::OkStatus();
}

std::shared_ptr<const irs::IndexFieldOptions> Store::CompactionOptions() {
  if (IsSearchTable()) {
    absl::MutexLock lock{&_layout_mutex};
    if (_layout.compaction_stale) {
      RebuildConfig(_layout.configs, _layout.building_index);
    }
    return _layout.compaction_config;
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
  GetSearchEngine().Maintenance().Enter(context).reset();
  WriteOut();
  const ManualCompactionSlot slot;
  const irs::AnnBuildEnv* env = slot.AnnEnv();
  for (size_t pass = 0; pass < 8; ++pass) {
    std::vector<std::vector<uint64_t>> buckets;
    {
      const auto snapshot = _table->ColdView();
      const auto segments = snapshot->Segments();
      if (segments.size() <= target) {
        break;
      }
      buckets.resize(target);
      for (size_t i = 0; i < segments.size(); ++i) {
        buckets[i % target].push_back(segments[i].Id());
      }
    }
    std::vector<yaclib::Future<GroupCompaction>> groups(buckets.size());
    irs::ParallelFor(irs::QueryWorkers(context), buckets.size(), [&](size_t b) {
      groups[b] = CompactGroupAsync(context, buckets[b], progress, env);
    });
    if (absl::c_any_of(groups,
                       [](const auto& group) { return !group.Ready(); })) {
      duckdb::TaskScheduler::BlockingScope blocking;
      yaclib::Wait(groups.begin(), groups.end());
    }
    absl::Status status;
    bool merged = false;
    bool contended = false;
    for (auto& group : groups) {
      const auto result = irs::GetReady(std::move(group));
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

yaclib::Future<Store::GroupCompaction> Store::CompactGroupAsync(
  duckdb::ClientContext& context, std::span<const uint64_t> ids,
  const irs::MergeWriter::FlushProgress& progress,
  const irs::AnnBuildEnv* env) {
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
  do {
    const auto field_options = CompactionOptions();
    result.status = (co_await CompactUnsafeAsync(
                       GetSearchEngine().Maintenance().Enter(context), group,
                       progress, empty, field_options.get(), env))
                      .res;
  } while (absl::IsUnavailable(result.status));
  result.merged = !empty;
  co_return result;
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
  auto stats = _table->Stats();
  _maintenance.Fill(stats);
  return stats;
}

std::shared_ptr<const StoreVersion> Store::ReplaceSegments(
  std::span<const irs::SegmentView* const> replaced,
  std::vector<SegmentReplacement> replacements) {
  SDB_ASSERT(_table);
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
    added.push_back(_table->SegmentUnit(std::move(written)));
  }
  SyncSegments();
  auto published = CommitReplace(ids, folded, std::move(added), std::move(maps),
                                 0, /*logged=*/true);
  _table->Rewritten(published->tick);
  return published;
}

void Store::AdvanceVersion(duckdb::ClientContext& context) {
  absl::MutexLockMaybe commits{_table ? &_table->CommitMutex() : nullptr};
  const auto before = _version.fetch_add(1);
  ConnectionContext::Get(context).Transaction().SearchTxn().FollowVersion(
    *this, before);
}

std::shared_ptr<const catalog::InvertedIndexConfig> Store::Config() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.config;
}

Store::VersionedConfig Store::ConfigToWrite() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return {.config = _layout.config, .version = _version.load()};
}

bool Store::IsCurrentConfig(const irs::IndexFieldOptions* options) const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.compaction_config.get() == options;
}

std::shared_ptr<const catalog::InvertedIndexConfig> Store::MergeConfigs(
  std::span<const IndexConfig> configs, std::span<const IndexConfig> retired,
  std::optional<duckdb::idx_t> skip) const {
  std::vector<catalog::InvertedIndexKey> keys;
  catalog::InvertedIndexFields fields;
  auto constraint_keys = _constraint_keys;
  const auto add = [&](const IndexConfig& index) {
    for (const auto& [id, field] : index.config->fields) {
      fields.emplace(id, field);
    }
    keys.insert(keys.end(), index.config->keys.begin(),
                index.config->keys.end());
    constraint_keys.insert(constraint_keys.end(),
                           index.config->constraint_keys.begin(),
                           index.config->constraint_keys.end());
  };
  for (const auto& index : configs) {
    if (index.oid != skip && index.oid != _id) {
      add(index);
    }
  }
  absl::c_for_each(retired, add);
  for (const auto& index : configs) {
    if (index.oid == _id) {
      add(index);
    }
  }
  for (const auto& key : constraint_keys) {
    fields.emplace(key.field,
                   catalog::InvertedIndexField{{.indexed_term_dict = true}});
  }
  auto merged = std::make_shared<catalog::InvertedIndexConfig>(
    std::move(keys), std::move(fields));
  merged->pk = catalog::PkColumnKind::None;
  merged->top_k_scorer = _topk_options;
  merged->row_group_size = _row_group_size;
  merged->codec_params.segment_target = 2 * _block_size;
  merged->declared_compression = _compression;
  merged->table_columns = *_table_columns;
  merged->constraint_keys = std::move(constraint_keys);
  return merged;
}

template<typename Configs>
void Store::RebuildConfig(Configs&& configs,
                          std::optional<duckdb::idx_t> building_index) {
  auto config = MergeConfigs(configs, {}, std::nullopt);
  auto scan_config =
    building_index ? MergeConfigs(configs, {}, building_index) : config;
  auto compaction_config =
    _layout.retired.empty()
      ? config
      : MergeConfigs(configs, _layout.retired, std::nullopt);
  SDB_IF_FAILURE("SearchTable::RebuildConfig") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  _layout.configs = std::forward<Configs>(configs);
  _layout.building_index = building_index;
  _layout.config = std::move(config);
  _layout.scan_config = std::move(scan_config);
  _layout.compaction_config = std::move(compaction_config);
  _layout.compaction_stale = false;
  ScanConfigChanged();
}

void Store::ScanConfigChanged() {
  if (_layout.owner != kNoLayoutOwner) {
    _layout.owner_changed = true;
    return;
  }
  _layout.published_config = _layout.scan_config;
  if (_table) {
    _table->SetConfig(_layout.published_config);
  }
}

void Store::MergeIndexConfig(
  duckdb::idx_t index_oid,
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  absl::MutexLock lock{&_layout_mutex};
  RebuildConfig(
    WithConfig(_layout.configs, IndexConfig{index_oid, std::move(config)}),
    _layout.building_index);
}

void Store::ClaimLayout(duckdb::ClientContext& context, std::string_view name,
                        TableChange change) {
  if (Dropped()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("could not serialize access due to concurrent update of \"", name,
              "\""));
  }
  ConnectionContext::Get(context).Transaction().ClaimSearchLayout(
    shared_from_this(), name, change);
}

void Store::ClaimExclusive(duckdb::ClientContext& context,
                           std::string_view name, Exclusive kind) {
  auto& session = ConnectionContext::Get(context).Transaction();
  session.ClaimSearchLayout(shared_from_this(), name, TableChange::Layout);
  session.SearchTxn().ClaimExclusive(shared_from_this(), kind);
  absl::MutexLock lock{&_layout_mutex};
  _layout.exclusive = kind;
}

Store::Exclusive Store::ExclusiveClaim() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.owner == kNoLayoutOwner ? Exclusive::None : _layout.exclusive;
}

bool Store::AcquireLayout(duckdb::transaction_t owner, std::string_view name,
                          TableChange change) {
  SDB_ASSERT(owner != kNoLayoutOwner);
  absl::MutexLock lock{&_layout_mutex};
  const bool acquired = _layout.owner != owner;
  if (acquired && _layout.owner != kNoLayoutOwner) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("table \"", name, "\" is being changed by another transaction"),
      ERR_HINT("Retry once that transaction commits or rolls back."));
  }
  _layout.owner = owner;
  if (change == TableChange::Schema) {
    SDB_ASSERT(IsSearchTable());
    if (!_layout.schema_undo) {
      _layout.schema_undo = SchemaUndo{
        .epoch = _schema_epoch.load(),
        .table_columns = *_table_columns,
        .compression = _compression,
        .constraint_keys = _constraint_keys,
      };
    }
    _schema_epoch.fetch_add(1);
  }
  return acquired;
}

void Store::ReleaseLayout(duckdb::transaction_t owner,
                          bool committed) noexcept {
  absl::MutexLockMaybe commits{!committed && _table ? &_table->CommitMutex()
                                                    : nullptr};
  absl::MutexLock lock{&_layout_mutex};
  SDB_ASSERT(_layout.owner == owner);
  if (committed) {
    AdoptOwnConfig();
  }
  _layout.owner = kNoLayoutOwner;
  _layout.exclusive = Exclusive::None;
  _layout.owner_changed = false;
  auto undo = std::exchange(_layout.schema_undo, std::nullopt);
  if (undo && !committed) {
    _schema_epoch.store(undo->epoch);
    _table_columns = std::move(undo->table_columns);
    _compression = std::move(undo->compression);
    _constraint_keys = std::move(undo->constraint_keys);
    RebuildConfig(_layout.configs, _layout.building_index);
    _version.fetch_add(1);
  }
}

std::shared_ptr<const catalog::InvertedIndexConfig> Store::OwnScanConfig(
  duckdb::transaction_t owner) const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.owner == owner && _layout.owner_changed ? _layout.scan_config
                                                         : nullptr;
}

void Store::CommitLayout(duckdb::transaction_t owner) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.owner == owner) {
    AdoptOwnConfig();
  }
}

void Store::PublishLayout(Tick commit) {
  if (_table) {
    _table->PublishConfig(commit);
  }
}

void Store::AdoptOwnConfig() noexcept {
  if (!_layout.owner_changed ||
      _layout.published_config == _layout.scan_config) {
    return;
  }
  _layout.published_config = _layout.scan_config;
  if (_table) {
    _table->SetConfig(_layout.published_config);
  }
}

void Store::AddTableColumns(const duckdb::ColumnList& columns) {
  absl::MutexLock lock{&_layout_mutex};
  _table_columns->merge(TableColumns(columns));
  _compression.merge(DeclaredCompression(columns));
  RebuildConfig(_layout.configs, _layout.building_index);
}

void Store::SetTableColumns(const duckdb::ColumnList& columns) {
  absl::MutexLock lock{&_layout_mutex};
  _table_columns = TableColumns(columns);
  _compression = DeclaredCompression(columns);
  RebuildConfig(_layout.configs, _layout.building_index);
}

void Store::SetConstraintKeys(std::vector<catalog::ConstraintKey> keys) {
  absl::MutexLock lock{&_layout_mutex};
  const auto same = [](const catalog::ConstraintKey& lhs,
                       const catalog::ConstraintKey& rhs) {
    return lhs.field == rhs.field && lhs.columns == rhs.columns &&
           lhs.types == rhs.types && lhs.expressions == rhs.expressions;
  };
  if (absl::c_equal(keys, _constraint_keys, same)) {
    return;
  }
  _constraint_keys = std::move(keys);
  RebuildConfig(_layout.configs, _layout.building_index);
}

void Store::AddReferencing(std::weak_ptr<const Referencing> referencing) {
  absl::MutexLock lock{&_referencing_mutex};
  std::erase_if(_referencing,
                [](const auto& entry) { return entry.expired(); });
  _referencing.push_back(std::move(referencing));
}

std::vector<std::shared_ptr<const Referencing>> Store::ReferencingKeys() const {
  std::vector<std::shared_ptr<const Referencing>> live;
  absl::MutexLock lock{&_referencing_mutex};
  std::erase_if(_referencing, [&](const auto& entry) {
    auto referencing = entry.lock();
    if (!referencing) {
      return true;
    }
    live.push_back(std::move(referencing));
    return false;
  });
  return live;
}

bool Store::HasReferencing() const {
  absl::ReaderMutexLock lock{&_referencing_mutex};
  return absl::c_any_of(_referencing,
                        [](const auto& entry) { return !entry.expired(); });
}

Store::BuildClaim Store::BeginIndexBuild(
  duckdb::ClientContext& context, duckdb::idx_t index_oid,
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  BuildClaim claim{*this, index_oid};
  absl::MutexLockMaybe commits{_table ? &_table->CommitMutex() : nullptr};
  uint64_t before = 0;
  {
    absl::MutexLock lock{&_layout_mutex};
    SDB_ASSERT(!_layout.building_index);
    RebuildConfig(
      WithConfig(_layout.configs, IndexConfig{index_oid, std::move(config)}),
      index_oid);
    before = _version.fetch_add(1);
  }
  ConnectionContext::Get(context).Transaction().SearchTxn().FollowVersion(
    *this, before);
  return claim;
}

void Store::FinishIndexBuild(duckdb::idx_t index_oid) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.building_index != index_oid) {
    return;
  }
  _layout.building_index.reset();
  _layout.scan_config = _layout.config;
  ScanConfigChanged();
}

void Store::AbortIndexBuild(duckdb::idx_t index_oid) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.building_index != index_oid) {
    return;
  }
  _layout.building_index.reset();
  std::erase_if(_layout.configs, [&](const IndexConfig& index) {
    return index.oid == index_oid;
  });
  _layout.config = _layout.scan_config;
  _layout.compaction_stale = true;
}

Store::BuildClaim::~BuildClaim() {
  if (_store) {
    _store->AbortIndexBuild(_index_oid);
  }
}

void Store::BuildClaim::Finish() {
  if (auto* store = std::exchange(_store, nullptr)) {
    store->FinishIndexBuild(_index_oid);
  }
}

bool Store::BuildInFlight() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return static_cast<bool>(_layout.building_index);
}

bool Store::HasIndexes() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return absl::c_any_of(_layout.configs, [&](const IndexConfig& index) {
    return index.oid != _id;
  });
}

void Store::RemoveIndexConfig(duckdb::idx_t index_oid) {
  absl::MutexLock lock{&_layout_mutex};
  const auto it = absl::c_find_if(
    _layout.configs,
    [&](const IndexConfig& index) { return index.oid == index_oid; });
  if (it == _layout.configs.end()) {
    return;
  }
  _layout.retired.push_back(*it);
  _layout.configs.erase(it);
  if (_layout.building_index == index_oid) {
    _layout.building_index.reset();
  }
  // only for remove we want removal to stay in case of merge configs failure
  // as this is DROP INDEX / Rollback and catalog already marked index as gone
  // so nobody will repeat this removal. This will leave field config not
  // updated but at least any next DLL will fix this and "stalled" fields will
  // be not emitted anymore. If we leave _configs without deletion this will be
  // not fixed until restart.
  RebuildConfig(_layout.configs, _layout.building_index);
}

void Store::ReleaseRetiredConfig(duckdb::idx_t index_oid) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (std::erase_if(_layout.retired, [&](const IndexConfig& index) {
        return index.oid == index_oid;
      }) != 0) {
    _layout.compaction_stale = true;
  }
}

TableReplay* Store::Replay() {
  EnsureOpen();
  return _table ? &_replay : nullptr;
}

void Store::CollectFiles(
  irs::containers::FlatHashSet<std::string>& files) const {
  if (OwnsFiles() && _table) {
    VisitSegmentFiles(*_table->HeadState(),
                      [&](std::string file) { files.insert(std::move(file)); });
  }
}

void Store::ScheduleRecovery(duckdb::ClientContext& context,
                             duckdb::TaskExecutor& replays) {
  EnsureOpen();
  if (!_table) {
    return;
  }
  irs::ReserveSegmentId(*catalog::SegmentIds(), _replay.Top());
  for (auto& [_, segment] : _replay.Segments()) {
    segment.opened = _table->OpenSegment(segment.logged);
  }
  for (auto& piece : _replay.Cut()) {
    replays.ScheduleTask(
      duckdb::make_uniq<RecoveryTask>(replays, [this, &context, &piece] {
        piece.written = ReplayPiece(context, _replay.Chunks(piece));
      }));
  }
}

irs::WrittenSegment Store::ReplayPiece(
  duckdb::ClientContext& context, std::span<const TableReplay::Chunk> chunks) {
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
  const auto docs = piece.session.Writer() ? piece.session.Writer()->Docs() : 0;
  SDB_ENSURE(docs == rows, "table ", _id, ": ", rows,
             " rows of its log indexed into ", docs, " documents");
  return piece.session.Seal();
}

bool Store::FinishReplay() {
  EnsureOpen();
  if (!_table) {
    return false;
  }
  const bool replayed = _replay.Replayed();
  const auto memory_end = _replay.MemoryEnd();
  auto manifest = _replay.Manifest();
  _table->Recover(std::move(_replay).Units(*_table), memory_end,
                  std::move(manifest));
  _replay = TableReplay{};
  return replayed;
}

std::shared_ptr<const StoreVersion> Store::PreloadState() const {
  return _table && !_remote && _on_disk ? _table->State() : nullptr;
}

}  // namespace sdb::search
