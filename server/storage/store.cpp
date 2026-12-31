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

#include "server/storage/store.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <ranges>
#include <span>
#include <utility>

#include "iresearch/formats/hnsw/bases.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/buffer/block_manager.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/lifecycle.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/log/record.hpp"
#include "server/catalog/transactions.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/storage/backup/pins.hpp"
#include "server/storage/log/log_entry.hpp"
#include "server/storage/maintenance/loop.hpp"
#include "server/storage/maintenance/merge_executor.hpp"
#include "server/storage/version_chain_impl.hpp"

namespace sdb::search {
namespace {

uint64_t NextStoreSerial() {
  static constinit std::atomic<uint64_t> gStores{0};
  return gStores.fetch_add(1, std::memory_order_relaxed);
}

std::shared_ptr<const StoreVersion> EmptyVersion(LayoutPtr layout) {
  auto version = std::make_shared<StoreVersion>();
  version->layout = std::move(layout);
  return version;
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
    files.append_range(std::views::as_rvalue(names));
    return false;
  });
  return files;
}

bool RemoveSegments(const std::string& root,
                    std::vector<irs::ReleasedSegment>& segments) {
  const auto files = UnpinnedFiles(root, segments);
  if (files.empty()) {
    return true;
  }
  auto& fs = catalog::StorageFileSystem();
  SDB_IF_FAILURE("pause_removal_midway") {
    fs.RemoveFile(fs.JoinPath(root, *absl::c_min_element(files)));
    SDB_PARK_ONCE_ON_FAILURE("pause_removal_midway");
  }
  SDB_IF_FAILURE("storage_removal_fails") {
    SDB_PARK_ONCE_ON_FAILURE("pause_failed_removal");
    return false;
  }
  return irs::RemoveIndexFiles(fs, root, files);
}

void RemoveUnpinned(const std::string& root, irs::ReleasedSegments& released) {
  auto segments = released.Take();
  if (!RemoveSegments(root, segments)) {
    released.Return(std::move(segments));
  }
}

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

NumbersPtr HeldByAll(std::span<const std::shared_ptr<const StoreEntry>> entries,
                     const Layout& layout) {
  if (absl::c_all_of(entries, [&](const auto& entry) {
        return entry->holds == layout.Holds();
      })) {
    return layout.Holds();
  }
  auto held = *layout.Holds();
  for (const auto& entry : entries) {
    held = held.Common(*entry->holds);
  }
  return std::make_shared<const Numbers>(std::move(held));
}

size_t MergeInputsMax(const Layout& layout) {
  if (!layout.Sort()) {
    return std::numeric_limits<size_t>::max();
  }
  SDB_IF_FAILURE("sorted_merge_4_inputs_max") { return 4; }
  return irs::kSortedMergeInputsMax;
}

std::vector<std::vector<uint64_t>> CompactionGroups(
  std::span<const irs::SegmentView> segments, const Layout& layout,
  size_t count) {
  SDB_ASSERT(count <= segments.size());
  std::vector<std::vector<uint64_t>> groups(count);
  const auto* const sort = layout.Sort();
  if (!sort) {
    for (size_t i = 0; i != segments.size(); ++i) {
      groups[i % count].push_back(segments[i].Id());
    }
    return groups;
  }
  uint64_t bytes = 0;
  for (const auto& segment : segments) {
    bytes += segment.Base().Bytes();
  }
  const auto order =
    irs::OrderByFirstRow(irs::MakeMergeDocMap(segments), *sort);
  size_t next = 0;
  for (auto& group : groups) {
    const auto share = bytes / count;
    uint64_t taken = 0;
    do {
      const auto& segment = segments[order[next]];
      group.push_back(segment.Id());
      taken += segment.Base().Bytes();
      ++next;
    } while (order.size() - next >= count &&
             taken + segments[order[next]].Base().Bytes() / 2 <= share);
    bytes -= taken;
    --count;
  }
  return groups;
}

irs::WrittenSegment RunMerge(irs::MergeWriter& merger, MergeInfo info,
                             const MergeContexts::Lease* lease,
                             bool presorted = true) {
  auto& engine = GetSearchEngine();
  const auto merge = engine.BackgroundMerges();
  const auto workers = engine.BackgroundWorkers(merge.threads);
  std::optional<MergeContexts::Lease> own;
  const auto& context = lease ? *lease : own.emplace(engine.Merges(), merge);
  const auto running = irs::StartMerge(
    *context, merger, info.merge_id, [] { return true; }, &workers, presorted);
  MergeRegistry::Entry entry{engine.Registry(), std::move(info), *running};
  std::optional<irs::WrittenSegment> merged;
  try {
    merged = running->Finish();
  } catch (const std::exception& e) {
    entry.Finish(MergeEnd::Failed, 0, 0, e.what());
    throw;
  }
  SDB_ASSERT(merged && merged->segment);
  const auto& segment = *merged->segment;
  entry.Finish(MergeEnd::Merged, segment.Docs(), segment.Bytes());
  return std::move(*merged);
}

template<typename Build, typename Apply>
void CommitOwn(const Store& store, Build&& build, Apply&& apply) {
  auto& transactions = catalog::Transactions::Get();
  std::optional<catalog::RecordBuffer> record;
  catalog::Transactions::Placed placed;
  {
    absl::MutexLock lock{&store.CommitMutex()};
    record = build();
    {
      absl::MutexLock sequence{&transactions.SequenceMutex()};
      if (store.IsDropped()) {
        record.reset();
      }
      placed = transactions.Place(record);
    }
    catalog::PastPlace(placed.commit, [&] { apply(placed.commit); });
  }
  if (placed.range.end != 0) {
    auto& log = *transactions.GetLog();
    log.Write(placed.range, *record);
    log.Sync(placed.range.end);
  }
  transactions.Publish(placed.commit, false, false);
}

}  // namespace

irs::SegmentWriterOptions Store::MergeOptions(const Layout& layout,
                                              bool to_disk) const {
  return {
    .scorer = layout.Scorer(),
    .field_options = layout.Config().get(),
    .sort = to_disk ? layout.Sort() : nullptr,
  };
}

Store::Store(catalog::Oid id, std::string path, bool read_only,
             LayoutPtr layout,
             std::shared_ptr<const catalog::LocationUse> location,
             irs::SegmentDirectory::RenumberType renumber)
  : _on_disk{!path.empty()},
    _read_only{read_only},
    _remote{duckdb::FileSystem::IsRemoteFile(path)},
    _serial{NextStoreSerial()},
    _memory{absl::StrCat(duckdb::MemoryFileSystem::PREFIX, _serial)},
    _root{_on_disk ? std::move(path)
                   : duckdb::FileSystem::JoinPath(_memory, "segments")},
    _location{std::move(location)},
    _layout{layout},
    _id{id} {
  SDB_ASSERT(id != 0);
  ApplyOptions(layout->Options());
  auto& fs = catalog::StorageFileSystem();
  const bool detached = _on_disk && _read_only;
  const auto hnsw = std::make_shared<irs::HnswBases>();
  _segments = std::make_shared<const irs::SegmentDirectory>(
    fs, _root, detached ? nullptr : _released, hnsw, !IsDurable(),
    std::move(renumber));
  _writes = detached
              ? std::make_shared<const irs::SegmentDirectory>(
                  fs, fs.JoinPath(_memory, "segments"), nullptr, hnsw, true)
              : _segments;
  if (layout->IsTable()) {
    _pieces = std::make_shared<const irs::SegmentDirectory>(
      fs, fs.JoinPath(_memory, "pieces"), nullptr, hnsw, true);
  }
  _versions.emplace(EmptyVersion(std::move(layout)));
  if (IsDurable()) {
    catalog::BeginStorageWork();
  }
}

Store::~Store() {
  const bool dropped = IsDropped() && IsDurable();
  const bool tidy =
    !IsDurable() || ((IsDropped() || CloseFiles()) && !IsBroken());
  _replay = {};
  _versions.reset();
  _writes.reset();
  _pieces.reset();
  _segments.reset();
  if (dropped) {
    catalog::BeginStorageWork();
    _released->Drop(
      [root = _root, location = std::move(_location)](
        std::vector<irs::ReleasedSegment> segments) mutable noexcept {
        if (segments.empty() && !location) {
          catalog::EndStorageWork(true);
          return;
        }
        catalog::RemoveStorage([root = std::move(root),
                                location = std::move(location),
                                segments = std::move(segments)] mutable {
          const bool tidy = RemoveSegments(root, segments);
          location.reset();
          return tidy;
        });
      });
  } else {
    _released->Close();
  }
  catalog::RemoveTree(_memory);
  if (IsDurable()) {
    catalog::EndStorageWork(tidy);
  }
}

bool Store::CloseFiles() {
  if (_versions) {
    const auto head = HeadState();
    _versions.reset();
    _writes.reset();
    RemoveUnpinned(_root, *_released);
    _released->Close();
  }
  return _released->Empty();
}

void Store::Start() {
  if (_read_only || IsDropped() || IsBroken()) {
    return;
  }
  _released->OnRelease([weak = weak_from_this()] noexcept {
    if (const auto store = weak.lock()) {
      store->RequestCleanup();
    }
  });
  GetSearchEngine().StartTasks(shared_from_this());
}

void Store::Break(std::string error) {
  absl::MutexLock lock{&_layout_mutex};
  if (_broken.empty()) {
    SDB_WARN(SEARCH, "the rows of table ", _id,
             " could not be read, it fails until the next start: ", error);
    _broken = std::move(error);
  }
  _released->Close();
  _released->Take();
}

void Store::RequireReadable() const {
  if (!IsBroken()) [[likely]] {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATA_CORRUPTED),
    ERR_MSG(CurrentLayout()->IsTable() ? "table" : "index", " with OID ", _id,
            " could not be read when the server started"),
    ERR_DETAIL(_broken),
    ERR_HINT("Restore its files and start the server again, or drop it."));
}

void Store::Renumber(absl::FunctionRef<catalog::Oid(catalog::Oid)> number) {
  absl::MutexLock commit{&_commit_mutex};
  _id = number(_id);
  SetLayout(Renumbered(*LockedLayout(), number));
  absl::MutexLock lock{&_state_mutex};
  auto next = SameEntries();
  next->layout = LockedLayout();
  next->SealView();
  _versions->ReplaceInitial(std::move(next));
}

LayoutPtr Store::CurrentLayout() const {
  absl::MutexLock lock{&_layout_mutex};
  return _layout;
}

const LayoutPtr& Store::LockedLayout() const noexcept
  ABSL_NO_THREAD_SAFETY_ANALYSIS {
  _commit_mutex.AssertHeld();
  return _layout;
}

void Store::SetLayout(LayoutPtr layout) noexcept {
  _commit_mutex.AssertHeld();
  ApplyOptions(layout->Options());
  absl::MutexLock lock{&_layout_mutex};
  _layout.swap(layout);
}

void Store::ApplyOptions(const StoreOptions& options) noexcept {
  _tasks_settings.compaction_interval_msec.store(options.compaction_interval_ms,
                                                 std::memory_order_relaxed);
  _tasks_settings.compaction_max_segments.store(options.compaction_max_segments,
                                                std::memory_order_relaxed);
  _tasks_settings.compaction_max_segments_bytes.store(
    options.compaction_max_segments_bytes, std::memory_order_relaxed);
  _tasks_settings.compaction_floor_segment_bytes.store(
    options.compaction_floor_segment_bytes, std::memory_order_relaxed);
  _segment_memory_max.store(options.segment_memory_max,
                            std::memory_order_relaxed);
}

LayoutClaim Store::Claimed() const noexcept {
  _commit_mutex.AssertHeld();
  return _claimed;
}

void Store::ClaimLayout(LayoutClaim claim, LayoutPtr layout) noexcept {
  _commit_mutex.AssertHeld();
  _claimed = claim;
  SetLayout(std::move(layout));
}

void Store::ClaimInstalled(Tick transaction) noexcept {
  _commit_mutex.AssertHeld();
  if (_claimed.transaction == transaction) {
    _claimed = {};
  }
}

void Store::EndClaim(Tick transaction) noexcept {
  if (IsDropped()) {
    return;
  }
  absl::MutexLock lock{&_commit_mutex};
  if (_claimed.transaction != transaction) {
    return;
  }
  _claimed = {};
  if (auto committed = LockedLayout()->WithoutAdded()) {
    SetLayout(std::move(committed));
  }
}

Store::ReindexClaim Store::ClaimReindex(duckdb::ClientContext& context,
                                        bool waits) {
  _reindex_state.fetch_add(kReindexWaiter, std::memory_order_relaxed);
  absl::Cleanup leave = [this] {
    _reindex_state.fetch_sub(kReindexWaiter, std::memory_order_relaxed);
  };
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  if (waits) {
    context.Await([this] {
      return !(_reindex_state.load(std::memory_order_relaxed) & kReindexing);
    });
  }
  const bool taken =
    _reindex_state.fetch_or(kReindexing, std::memory_order_acquire) &
    kReindexing;
  return ReindexClaim{taken ? nullptr : this};
}

void Store::ReindexReleaser::operator()(Store* store) const noexcept {
  if (store->_reindex_state.fetch_and(
        ~kReindexing, std::memory_order_release) >= kReindexWaiter) {
    duckdb::ClientContext::Notify();
  }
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
  Versions().Prune(running, published);
}

bool Store::FreeVersions() { return Versions().FreeRetired(); }

void Store::Settle() {
  if (!Unsettled()) {
    return;
  }
  WriteOut();
}

bool Store::TrySettle(const MergeContexts::Lease& lease) {
  SDB_ASSERT(_pieces);
  if (IsDropped()) {
    return false;
  }
  if (!_write_out_mutex.TryLock()) {
    SDB_PARK_ONCE_ON_FAILURE("pause_settle_gave_up");
    return false;
  }
  absl::Cleanup unlock = [this] ABSL_NO_THREAD_SAFETY_ANALYSIS {
    _write_out_mutex.Unlock();
  };
  while (WriteOutLocked(&lease)) {
  }
  return true;
}

void Store::Pack() {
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
    CommitUnlogged([&](Tick tick) {
      Reopen(tick, laid_out);
      _storage_tick.store(tick, std::memory_order_release);
    });
  }
}

irs::SegmentLimits Store::Limits(const Layout& layout) const noexcept {
  irs::SegmentLimits limits;
  const auto& options = layout.Options();
  if (const auto docs = options.segment_docs_max; docs != 0) {
    limits.docs = std::min<uint32_t>(docs, irs::doc_limits::kMaxDocs);
  }
  if (!layout.IsTable()) {
    SDB_IF_FAILURE("segment_1000_docs_max") { limits.docs = 1000; }
  }
  if (const auto memory = options.segment_memory_max; memory != 0) {
    limits.memory = memory;
  }
  return limits;
}

irs::SegmentSession Store::Session(const Layout& layout) const {
  irs::SegmentSession session{_writes,
                              {
                                .scorer = layout.Scorer(),
                                .workers = &BuildWorkers(),
                                .sort = layout.Sort(),
                              },
                              catalog::SegmentIds(),
                              Limits(layout)};
  session.SetFieldOptions(layout.Config());
  return session;
}

Store::Piece Store::StartPiece(const Layout& layout, uint64_t id) const {
  SDB_ASSERT(_pieces);
  Piece piece{
    .session = {_pieces,
                {.scorer = layout.Scorer(), .workers = &BuildWorkers()},
                catalog::SegmentIds(),
                Limits(layout)},
    .id = id,
  };
  piece.session.SetFieldOptions(layout.Config());
  piece.session.SetHot(piece.id);
  return piece;
}

void Store::PiecesAdded() noexcept {
  if (!OverBudget() && !HasMergeRun()) {
    return;
  }
  RunCoalesced(
    &Store::_piece_requests, [](Store& store) { store.MaintainPieces(); },
    "writing out the rows it holds in memory");
}

void Store::RunCoalesced(std::atomic<uint64_t> Store::* requests,
                         void (*work)(Store&), std::string_view what) noexcept {
  auto& runtime = irs::AsyncRuntime::Get();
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
                     " failed: ", e.what());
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
  if (!_pieces || IsDropped()) {
    return;
  }
  for (;;) {
    absl::MutexLock lock{&_write_out_mutex};
    const auto pieces = PieceBytes();
    const auto dirty = DirtyBytes();
    if (pieces + dirty < _segment_memory_max.load(std::memory_order_relaxed)) {
      const auto run = MergeRun();
      if (run.empty()) {
        return;
      }
      MergePiecesLocked(run);
      continue;
    }
    if (pieces < dirty) {
      break;
    }
    WriteOutLocked(nullptr);
  }
  RewriteDirtiest();
}

void Store::RewriteDirtiest() {
  if (IsDropped()) {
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
                  MergeOrigin::Rewrite, fold, [] { return true; },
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

void Store::MergePiecesLocked(
  std::span<const std::shared_ptr<const StoreEntry>> pieces) {
  const auto layout = CurrentLayout();
  const auto views = Store::PieceView(pieces, /*keep_deleted=*/true);
  const auto id = irs::NextSegmentId(catalog::SegmentIds());
  uint64_t docs = 0;
  for (const auto& piece : pieces) {
    docs += piece->Docs();
  }
  irs::MergeWriter merger{_pieces, MergeOptions(*layout, /*to_disk=*/false)};
  merger.Reset(views);
  irs::WrittenSegment written;
  if (docs < layout->Options().row_group_size) {
    written = merger.FlushPiece(id);
  } else {
    const auto live = Store::PieceView(pieces, /*keep_deleted=*/false);
    written = RunMerge(
      merger, DescribeMerge(id, _serial, MergeOrigin::Pieces, live), nullptr);
    irs::RemoveIndexFiles(catalog::StorageFileSystem(), _pieces->Root(),
                          irs::SegmentFileNames(written.segment->Files()));
  }
  SDB_ASSERT(written.segment);
  auto maps = MergeMaps(pieces, views, merger, id, /*sorted=*/false);
  std::vector<std::shared_ptr<StoreEntry>> added;
  added.push_back(PieceEntry(
    {.written = std::move(written), .holds = HeldByAll(pieces, *layout)},
    pieces.front()->first, *layout, pieces));
  CommitReplace(Ids(pieces), Folded(pieces), std::move(added), std::move(maps),
                0, /*logged=*/false);
  SDB_PARK_ONCE_ON_FAILURE("pause_search_pieces_merged");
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
  CommitOwn(
    *this,
    [&] {
      prepared.emplace(PrepareReplace(replaced, folded, std::move(added),
                                      std::move(maps), memory_below));
      std::optional<catalog::RecordBuffer> record;
      if (logged && IsDurable() && !Empty(prepared->delta)) {
        record = catalog::RowsRecord(_id, prepared->delta);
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
  CommitOwn(
    *this, [] { return std::optional<catalog::RecordBuffer>{}; }, apply);
}

void Store::WriteOut() {
  if (!_pieces || IsDropped()) {
    return;
  }
  absl::MutexLock lock{&_write_out_mutex};
  while (WriteOutLocked(nullptr)) {
  }
}

bool Store::WriteOutLocked(const MergeContexts::Lease* lease) {
  auto memory = InMemory();
  auto& pieces = memory.pieces;
  if (pieces.empty()) {
    return false;
  }
  const auto layout = CurrentLayout();
  const bool complete = layout->Complete(pieces.front()->holds);
  bool rest = false;
  uint64_t docs = 0;
  const auto docs_max = PieceDocsMax();
  const auto inputs_max = MergeInputsMax(*layout);
  for (size_t i = 0; i < pieces.size(); ++i) {
    docs += pieces[i]->Docs();
    if (docs > docs_max || i == inputs_max ||
        layout->Complete(pieces[i]->holds) != complete) {
      SDB_ASSERT(i != 0);
      memory.end = pieces[i]->first;
      pieces.resize(i);
      rest = true;
      break;
    }
  }
  const auto views = Store::PieceView(pieces, /*keep_deleted=*/false);
  const auto id = irs::NextSegmentId(catalog::SegmentIds());
  irs::MergeWriter merger{_writes, MergeOptions(*layout, /*to_disk=*/true)};
  merger.Reset(views);
  auto written = RunMerge(
    merger, DescribeMerge(id, _serial, MergeOrigin::WriteOut, views), lease,
    /*presorted=*/false);
  SDB_IF_FAILURE("search_cleanup_during_write_out") {
    RemoveUnpinned(_root, *_released);
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_search_write_out");
  irs::SyncSegments({&written, 1});
  auto maps = MergeMaps(pieces, views, merger, id, layout->Sort());
  std::vector<std::shared_ptr<StoreEntry>> added;
  added.push_back(SegmentEntry(
    {.written = std::move(written), .holds = HeldByAll(pieces, *layout)}));
  SyncSegments();
  CommitReplace(Ids(pieces), Folded(pieces), std::move(added), std::move(maps),
                memory.end, /*logged=*/true);
  NudgeCompaction();
  return rest;
}

std::optional<catalog::RecordBuffer> Store::SnapshotRecord(
  const StoreVersion& state, irs::Parallel parallel) const {
  const auto& stored = state.layout->CommittedConfig()->table_columns;
  StoreDelta delta;
  if (state.insertion_order) {
    delta.insertion_order = 0;
    delta.first_place = state.first_place;
  }
  for (const auto& entry : state.entries) {
    const auto deleted =
      entry->deleted && !entry->deleted->Empty() ? entry->deleted : nullptr;
    if (!entry->piece) {
      delta.add.push_back(entry->segment->Entry());
      if (state.insertion_order) {
        delta.runs.push_back(entry->runs);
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
  if (Empty(delta)) {
    return std::nullopt;
  }
  return catalog::RowsRecord(_id, delta);
}

ResultWithTime Store::CleanupUnsafe() {
  const auto begin = duckdb::TimePoint::Tick();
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
  auto result = RemoveReleased();
  SDB_PARK_ONCE_ON_FAILURE("search_cleanup_after_remove");
  const auto time_ms = static_cast<uint64_t>(begin.ElapsedMillis());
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
      absl::StrCat("caught exception while cleaning up ", _id, ": ", e.what()));
  }
  return absl::OkStatus();
}

void Store::RequestCleanup() noexcept {
  RunCoalesced(&Store::_cleanup_requests, &DoCleanup, "cleaning up its files");
}

std::shared_ptr<Store::Merge> Store::Claim(MergeOrigin origin,
                                           const irs::CompactionPolicy& policy,
                                           irs::MergeProgress progress,
                                           const irs::Workers& workers) {
  return std::make_shared<Merge>(shared_from_this(), origin, policy,
                                 std::move(progress), workers);
}

ResultWithTime Store::CompactUnsafe(const irs::CompactionPolicy& policy,
                                    const irs::MergeProgress& progress,
                                    bool& empty_compaction,
                                    const irs::Workers& workers,
                                    const MergeWorkers& merge) {
  MergeOutcome outcome;
  absl::Notification finished;
  Merge::Submit(Claim(MergeOrigin::Vacuum, policy, progress, workers), merge,
                [&](const MergeOutcome& result) {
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

Store::Merge::Merge(std::shared_ptr<Store> owner, MergeOrigin origin,
                    const irs::CompactionPolicy& policy,
                    irs::MergeProgress progress, const irs::Workers& workers)
  : _store{std::move(owner)},
    _counted{*_store},
    _progress{std::move(progress)},
    _workers{workers},
    _begin{duckdb::TimePoint::Tick()},
    _origin{origin} {
  if (!_entered || _store->IsDropped()) {
    return;
  }
  auto& store = *_store;
  SDB_PARK_ONCE_ON_FAILURE("search_compaction_before_selection");
  try {
    _cold = store.ColdView();
    const auto before = store.CurrentLayout();
    _claim = store._claims.Select(
      policy, _cold->Segments(), MergeInputsMax(*before),
      [&](size_t i) { return before->Complete(_cold->entries[i]->holds); });
    if (_claim.Empty()) {
      return;
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_irs_compaction_registered");
    _layout = store.CurrentLayout();
    _views.reserve(_claim.Segments().size());
    _entries.reserve(_claim.Segments().size());
    for (const auto* segment : _claim.Segments()) {
      const auto& entry = _cold->entries[segment - _cold->Segments().data()];
      if (!_layout->Complete(entry->holds)) {
        _claim = {};
        return;
      }
      _entries.push_back(entry);
    }
    if (_cold->insertion_order) {
      absl::c_sort(_entries, [](const auto& lhs, const auto& rhs) {
        return lhs->runs->front().place < rhs->runs->front().place;
      });
    }
    for (const auto& entry : _entries) {
      _views.push_back(entry->View());
    }
    _id = irs::NextSegmentId(catalog::SegmentIds());
    _merger.emplace(store._writes,
                    store.MergeOptions(*_layout, /*to_disk=*/true));
    _merger->Reset(_views);
  } catch (const std::exception& e) {
    _claim = {};
    _error = absl::InternalError(
      absl::StrCat("compaction of table ", store._id, " failed: ", e.what()));
    return;
  }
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
    auto running = irs::StartMerge(
      **self._lease, *self._merger, self._id,
      [&self] { return self.Progress(); }, &self._workers);
    self._entry.emplace(
      GetSearchEngine().Registry(),
      DescribeMerge(self._id, self._store->_serial, self._origin, self._views),
      *running);
    self._running = std::move(running);
  } catch (const std::exception& e) {
    self._error = absl::InternalError(absl::StrCat(
      "compaction of table ", self._store->_id, " failed: ", e.what()));
    End(std::move(merge));
    return;
  }
  self._running->OnFinished([merge = std::move(merge)] mutable noexcept {
    irs::AsyncRuntime::Get()
      .Run([merge = std::move(merge)] mutable { End(std::move(merge)); })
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
  auto end = MergeEnd::Stopped;
  uint64_t output_docs = 0;
  uint64_t output_bytes = 0;
  std::string error;
  if (_running) {
    SDB_ASSERT(_error.ok());
    try {
      if (auto written = _running->Finish(); written && !store.IsDropped()) {
        SDB_ASSERT(written->segment);
        output_docs = written->segment->Docs();
        output_bytes = written->segment->Bytes();
        irs::SyncSegments({&*written, 1});
        SDB_PARK_ONCE_ON_FAILURE("pause_search_compact_before_publish");
        auto maps = MergeMaps(_entries, _views, *_merger, _id, _layout->Sort());
        store.SyncSegments();
        std::vector<std::shared_ptr<StoreEntry>> added;
        added.push_back(
          store.SegmentEntry({.written = std::move(*written),
                              .holds = HeldByAll(_entries, *_layout)}));
        store.CommitReplace(Ids(_entries), Folded(_entries), std::move(added),
                            std::move(maps), 0, /*logged=*/true);
        outcome.merged = true;
        end = MergeEnd::Merged;
      }
    } catch (const std::exception& e) {
      std::string message = e.what();
      _error = absl::InternalError(
        absl::StrCat("compaction of table ", store._id, " failed: ", message));
      end = MergeEnd::Failed;
      error = std::move(message);
    }
  }
  if (_entry) {
    _entry->Finish(end, output_docs, output_bytes, std::move(error));
  }
  outcome.status = std::move(_error);
  outcome.time_ms = static_cast<uint64_t>(_begin.ElapsedMillis());
  store._maintenance.RecordCompaction(outcome.status, !outcome.merged,
                                      outcome.time_ms);
  if (outcome.merged) {
    store.RequestCleanup();
  }
  return outcome;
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
  const auto layout = CurrentLayout();
  const auto inputs_max = MergeInputsMax(*layout);
  for (size_t pass = 0; pass < 8; ++pass) {
    std::vector<std::vector<uint64_t>> groups;
    std::vector<uint64_t> bytes;
    {
      const auto snapshot = ColdView();
      const auto segments = snapshot->Segments();
      if (segments.size() <= target &&
          absl::c_none_of(segments, &irs::SegmentView::HasChanges)) {
        break;
      }
      const auto count = std::min<size_t>(target, segments.size());
      for (auto& bucket : CompactionGroups(segments, *layout, count)) {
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
      for (const auto& ids : groups) {
        auto& sum = bytes.emplace_back(0);
        for (const auto& segment : segments) {
          const bool merges = ids.size() != 1 || segment.HasChanges();
          if (merges && absl::c_linear_search(ids, segment.Id())) {
            sum += segment.Base().Bytes();
          }
        }
      }
    }
    const auto total =
      std::max<uint64_t>(absl::c_accumulate(bytes, uint64_t{0}), 1);
    std::vector<GroupCompaction> results(groups.size());
    irs::ParallelFor(irs::QueryWorkers(context), groups.size(), [&](size_t g) {
      const auto threads = std::max<uint64_t>(
        irs::math::DivCeil64(merge.threads * bytes[g], total), 1);
      results[g] = CompactGroup(groups[g], progress, workers,
                                {.account = merge.account, .threads = threads});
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
  result.status = CompactUnsafe(group, progress, empty, workers, merge).res;
  result.merged = !empty;
  return result;
}

void Store::AwaitMerges(duckdb::ClientContext& context) {
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  context.Await(
    [this] { return _merges.load(std::memory_order_acquire) == 0; });
}

std::optional<StaleSegments> Store::ClaimStale(duckdb::ClientContext& context,
                                               uint64_t bytes_max) {
  for (;;) {
    WriteOut();
    auto version = ColdView();
    const auto layout = CurrentLayout();
    const auto stale = [&](size_t i) {
      return !layout->Complete(version->entries[i]->holds);
    };
    const auto segments = version->Segments();
    uint64_t live = 0;
    for (size_t i = 0; i != segments.size(); ++i) {
      if (stale(i)) {
        live += segments[i].LiveDocs();
      }
    }
    if (live == 0) {
      return std::nullopt;
    }
    if (auto claim = _claims.Take(segments, bytes_max, stale); !claim.Empty()) {
      return StaleSegments{
        .version = std::move(version),
        .layout = CurrentLayout(),
        .claim = std::move(claim),
        .live = live,
      };
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_search_backfill_floor_retry");
    absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
    context.Await([&] { return !_claims.AnyClaimed(segments, stale); });
  }
}

StoreStats Store::GetStats() const {
  auto stats = VersionStats();
  _maintenance.Fill(stats);
  return stats;
}

std::shared_ptr<const StoreVersion> Store::ReplaceSegments(
  std::span<const irs::SegmentView* const> replaced, const Layout& layout,
  std::vector<SegmentReplacement> replacements) {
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
    added.push_back(
      SegmentEntry({.written = std::move(written), .holds = layout.Holds()}));
  }
  SyncSegments();
  return CommitReplace(ids, folded, std::move(added), std::move(maps), 0,
                       /*logged=*/true);
}

void Store::CollectFiles(
  irs::containers::FlatHashSet<std::string>& files) const {
  if (!IsDurable()) {
    return;
  }
  VisitSegmentFiles(*HeadState(),
                    [&](std::string file) { files.insert(std::move(file)); });
  for (const auto& [_, segment] : _replay.Segments()) {
    absl::c_move(irs::SegmentFileNames(segment.logged.files),
                 std::inserter(files, files.end()));
  }
}

void Store::ScheduleRecovery(duckdb::ClientContext& context,
                             duckdb::TaskExecutor& replays) {
  if (IsBroken()) {
    return;
  }
  try {
    irs::ReserveSegmentId(catalog::SegmentIds(), _replay.Top());
    for (auto& [_, segment] : _replay.Segments()) {
      segment.opened = OpenSegment(segment.logged);
    }
    for (auto& piece : _replay.Cut()) {
      replays.ScheduleTask(
        [this, &context, &piece] {
          try {
            piece.written =
              ReplayPiece(context, *CurrentLayout(), _replay.Chunks(piece));
          } catch (const std::exception& e) {
            Break(e.what());
          }
        },
        "SearchRecovery");
    }
  } catch (const std::exception& e) {
    Break(e.what());
  }
}

irs::WrittenSegment Store::ReplayPiece(
  duckdb::ClientContext& context, const Layout& layout,
  std::span<const StoreReplay::Chunk> chunks) {
  SDB_IF_FAILURE("search_replay_piece_fails") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto piece = StartPiece(layout, irs::NextSegmentId(catalog::SegmentIds()));
  uint64_t rows = 0;
  {
    const auto sink = connector::MakeTableSink(piece.session, layout, context);
    const auto* columns = chunks.front().columns.get();
    for (const auto& chunk : chunks) {
      if (*chunk.columns != *columns) {
        sink->ForgetSlots();
      }
      columns = chunk.columns.get();
      connector::WriteChunkToSearchSink(*sink, *chunk.rows, *chunk.columns);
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
  if (IsBroken()) {
    return false;
  }
  try {
    const bool replayed = _replay.Replayed();
    Recover(std::move(_replay));
    _replay = StoreReplay{};
    return replayed;
  } catch (const std::exception& e) {
    Break(e.what());
    return false;
  }
}

}  // namespace sdb::search
