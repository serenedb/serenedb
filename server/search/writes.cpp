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

#include "search/writes.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>

#include "catalog/directory.h"
#include "catalog/session.h"
#include "catalog/transaction.h"
#include "catalog/transactions.h"
#include "catalog/version.h"
#include "search/log_entry.h"
#include "search/row_rules.h"
#include "search/task.h"

namespace sdb::search {
namespace {

void AddTouched(StoreWrites& w, Tick snapshot,
                std::shared_ptr<const irs::DocRemoval> rows) {
  if (w.touched.empty() || w.touched.back().snapshot != snapshot) {
    w.touched.push_back({.snapshot = snapshot});
  }
  w.touched.back().rows.push_back(std::move(rows));
}

void TakeRemovals(std::vector<std::shared_ptr<const irs::DocRemoval>>& removals,
                  absl::FunctionRef<bool(uint64_t segment)> taken,
                  absl::FunctionRef<void(const irs::DocumentMask& docs)> take) {
  for (auto& removal : removals) {
    if (absl::c_none_of(removal->groups, [&](const auto& group) {
          return taken(group.segment);
        })) {
      continue;
    }
    auto rest = std::make_shared<irs::DocRemoval>();
    for (const auto& group : removal->groups) {
      if (taken(group.segment)) {
        take(group.docs);
        continue;
      }
      rest->groups.push_back(
        {.segment = group.segment,
         .docs = irs::DocumentMaskBuilder{group.docs}.Finish(
           irs::DocumentMaskBuilder::kCanonical)});
    }
    removal = std::move(rest);
  }
  std::erase_if(removals,
                [](const auto& removal) { return removal->groups.empty(); });
}

std::shared_ptr<const irs::DocumentMask> TakeRowRemovals(
  std::vector<std::shared_ptr<const irs::DocRemoval>>& removals,
  uint64_t rows_id) {
  irs::DocumentMaskBuilder taken;
  TakeRemovals(
    removals, [&](uint64_t segment) { return segment == rows_id; },
    [&](const irs::DocumentMask& docs) { taken.Merge(docs); });
  if (taken.Empty()) {
    return nullptr;
  }
  return std::make_shared<const irs::DocumentMask>(std::move(taken).Finish());
}

void ForEachLiveChunk(duckdb::ColumnDataCollection& rows,
                      const irs::DocumentMask* removed, const auto& visit) {
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE};
  std::array<uint64_t, STANDARD_VECTOR_SIZE / 64 + 1> words;
  auto doc = irs::doc_limits::kMin;
  for (auto& chunk : rows.Chunks()) {
    const auto count = chunk.size();
    const uint32_t first = doc;
    doc += count;
    if (removed) {
      SDB_ASSERT(0 < count && count <= STANDARD_VECTOR_SIZE);
      const uint32_t first_word = first / 64;
      removed->Words(first_word, std::span{words}.first(
                                   (first + count - 1) / 64 - first_word + 1));
      duckdb::idx_t kept = 0;
      for (duckdb::idx_t i = 0; i < count; ++i) {
        const auto bit = first + i - uint64_t{first_word} * 64;
        if (((words[bit / 64] >> (bit % 64)) & 1) == 0) {
          live.set_index(kept++, i);
        }
      }
      if (kept == 0) {
        continue;
      }
      if (kept != count) {
        chunk.Slice(live, kept);
      }
    }
    visit(chunk);
  }
}

LayoutPtr LayoutOf(const StoreWrites& w) {
  return w.own_layout ? w.layout : w.store->CurrentLayout();
}

void ForgetKeys(StoreWrites& w) {
  w.buffered_keys.Clear();
  w.keyed_rows = 0;
  w.checked_segments = 0;
  w.checked.reset();
  w.statement_references.clear();
  w.statement_heap.Destroy();
  w.related_checked.clear();
}

void AdoptLayout(StoreWrites& w, LayoutPtr layout) {
  if (w.layout == layout) {
    return;
  }
  const bool same = absl::c_equal(
    w.Keys(), layout->Committed().keys, [](const auto& lhs, const auto& rhs) {
      return lhs.key.field == rhs.key.field;
    });
  w.layout = std::move(layout);
  if (!same) {
    ForgetKeys(w);
  }
}

void ResetPin(StoreWrites& w) noexcept {
  w.pinned.store(nullptr, std::memory_order_relaxed);
  w.pin.reset();
}

void ForgetRows(StoreWrites& w) {
  w.transactions.clear();
  w.own_segments.clear();
  w.own_maps.clear();
  w.definitions.clear();
  w.checked_rules.clear();
  w.unknown_rules.clear();
  w.touched.clear();
  w.verified_keys.clear();
  w.verified_references.clear();
  w.verified_rules.clear();
  w.removed_keys.clear();
  w.removed_rows = false;
  w.changes = {};
  w.manifest.reset();
  ++w.rows_generation;
  ++w.revision;
  ForgetKeys(w);
  ResetPin(w);
}

void FlushRows(duckdb::ClientContext& context, StoreWrites& w) {
  auto& store = *w.store;
  auto& changes = w.changes;
  SDB_ASSERT(changes.HasBufferedRows());
  const auto rows_id = OwnRowsId(w.rows_generation);
  const auto mask = TakeRowRemovals(changes.removals, rows_id);
  const auto layout = LayoutOf(w);
  auto trx = std::make_unique<irs::SegmentSession>(store.Session(*layout));
  {
    const auto sink = connector::MakeTableSink(*trx, *layout, context);
    ForEachLiveChunk(*changes.collection, mask.get(),
                     [&](duckdb::DataChunk& chunk) {
                       connector::WriteChunkToSearchSink(*sink, chunk,
                                                         changes.column_ids);
                     });
  }
  uint32_t rank = 0;
  const auto first_map = w.own_maps.size();
  const auto flushed = trx->Flush(/*sync=*/true);
  irs::containers::ReserveMore(w.own_maps, flushed.size());
  irs::containers::ReserveMore(w.own_segments, flushed.size());
  for (const auto& segment : flushed) {
    const auto docs = segment.segment->Docs();
    irs::AppendDocMaps(
      {
        .source = rows_id,
        .target = segment.segment->Id(),
        .mask = mask,
        .rank_begin = rank,
        .rank_end = rank + docs,
      },
      segment.fed_docs, w.own_maps);
    rank += docs;
    w.own_segments.push_back({.written = segment, .holds = layout->Holds()});
  }
  CarrySegmentPatches(changes.patches, rows_id,
                      std::span{w.own_maps}.subspan(first_map));
  w.transactions.push_back(std::move(trx));
  changes.ClearBufferedRows();
  ++w.rows_generation;
}

size_t BuildPiece(duckdb::ClientContext& context, StoreWrites& w,
                  const Layout& layout) {
  auto piece = w.store->StartPiece(layout, w.piece_id);
  size_t chunks = 0;
  {
    const auto sink = connector::MakeTableSink(piece.session, layout, context);
    ForEachLiveChunk(*w.packed_rows, w.packed_removed.get(),
                     [&](duckdb::DataChunk& chunk) {
                       connector::WriteChunkToSearchSink(*sink, chunk,
                                                         w.changes.column_ids);
                       ++chunks;
                     });
  }
  w.piece = {};
  if (const auto* writer = piece.session.Writer();
      writer && writer->Docs() != 0) {
    w.piece = {.written = piece.session.Seal(), .holds = layout.Holds()};
  }
  return chunks;
}

bool Owned(const StoreWrites& w, uint64_t id) {
  return id >= OwnRowsId(w.rows_generation) ||
         absl::c_any_of(w.own_segments, [&](const HeldSegment& segment) {
           return segment.written.segment->Id() == id;
         });
}

bool Knows(const catalog::Definition& definition, catalog::Oid rule) {
  return absl::c_any_of(
    static_cast<const catalog::TableDefinition&>(definition).constraints,
    [&](const catalog::Constraint& constraint) {
      return constraint.oid == rule;
    });
}

std::vector<catalog::Oid> UnknownRules(const StoreWrites& w,
                                       const Layout& layout) {
  std::vector<catalog::Oid> unknown;
  if (w.definitions.empty() ||
      (w.unknown_rules.empty() && w.definitions.size() == 1 &&
       w.definitions.front() == layout.Definition())) {
    return unknown;
  }
  for (const auto rule : layout.Rules()) {
    if (absl::c_linear_search(w.checked_rules, rule)) {
      continue;
    }
    if (absl::c_linear_search(w.unknown_rules, rule) ||
        !absl::c_all_of(w.definitions, [&](const auto& definition) {
          return Knows(*definition, rule);
        })) {
      unknown.push_back(rule);
    }
  }
  return unknown;
}

std::vector<RowsToCheck> OwnRows(const StoreWrites& w,
                                 const StoreVersion& view) {
  std::vector<RowsToCheck> rows;
  const auto segments = view.Segments();
  for (const auto& segment : segments) {
    const auto id = segment.Id();
    if (Owned(w, id) ||
        (w.piece.written.segment && w.piece.written.segment->Id() == id)) {
      rows.push_back({.segment = segment});
      continue;
    }
    const auto patch =
      absl::c_find_if(w.changes.patches, [&](const SegmentPatch& own) {
        return own.segment == id;
      });
    if (patch == w.changes.patches.end()) {
      continue;
    }
    irs::DocumentMaskBuilder docs{PatchedDocs(*patch)};
    if (const auto* deleted = segment.Deleted()) {
      docs.Subtract(*deleted);
    }
    if (!docs.Empty()) {
      rows.push_back({.segment = segment,
                      .rows = std::make_shared<const irs::DocumentMask>(
                        std::move(docs).Finish())});
    }
  }
  return rows;
}

}  // namespace

Tick Writes::Snapshot() const noexcept { return _transaction.Snapshot(); }

catalog::WalkCounters& Writes::Walks() const noexcept {
  return _transaction.GetSession().Slot().walks;
}

void Writes::WaitFor(Tick commit) noexcept {
  auto seen = _conflict.load(std::memory_order_relaxed);
  while (seen < commit && !_conflict.compare_exchange_weak(
                            seen, commit, std::memory_order_relaxed)) {
  }
}

void Writes::Lose(const StoreWrites& w) {
  WaitFor(catalog::Transactions::Get().LastPlaced());
  const auto table = TableOf(w);
  catalog::ThrowConcurrentUpdate(table ? std::string_view{table->header.name}
                                       : std::string_view{});
}

StoreWrites& Writes::EnsureStoreWrites(const std::shared_ptr<Store>& store) {
  store->RequireReadable();
  absl::MutexLock lock{&_mutex};
  auto& w = _writes[store.get()];
  if (!w.store) {
    w.store = store;
    w.layout = store->CurrentLayout();
    const auto* state = store->VersionAt(Snapshot(), Walks()).state.get();
    w.pin.emplace(
      StoreWrites::Pin{.state = state, .manifest = state->manifest.get()});
    w.pinned.store(&*w.pin, std::memory_order_relaxed);
    w.listed = _listed.load(std::memory_order_relaxed);
    _listed.store(&w, std::memory_order_release);
  }
  return w;
}

StoreWrites* Writes::FindStoreWrites(const Store& store) const {
  for (auto* w = _listed.load(std::memory_order_acquire); w; w = w->listed) {
    if (w->store.get() == &store) {
      return w;
    }
  }
  return nullptr;
}

const StoreWrites::Pin& Writes::EnsurePin(duckdb::ClientContext& context,
                                          StoreWrites& w) {
  if (const auto* pin = w.pinned.load(std::memory_order_acquire)) {
    return *pin;
  }
  absl::MutexLock lock{&w.mutex};
  if (w.pin) {
    return *w.pin;
  }
  const auto snapshot = Snapshot();
  if (w.rewritten && w.rewritten->written > snapshot) {
    Lose(w);
  }
  const auto* state = w.rewritten
                        ? w.rewritten.get()
                        : w.store->VersionAt(snapshot, Walks()).state.get();
  if (!LayoutOf(w)->Committed().indexes.empty() &&
      w.changes.HasBufferedRows()) {
    FlushRows(context, w);
  }
  auto& pin = w.pin.emplace(StoreWrites::Pin{
    .state = state,
    .manifest = w.manifest ? w.manifest.get() : state->manifest.get(),
    .revision = w.revision});
  if (const auto own = w.Own(); HasOwn(own)) {
    pin.own = w.store->View(*state, own);
  }
  w.pinned.store(&pin, std::memory_order_release);
  return pin;
}

ReadView Writes::Read(duckdb::ClientContext& context, Store& store) {
  if (auto* w = FindStoreWrites(store)) {
    const auto& pin = EnsurePin(context, *w);
    return {
      .version = &pin.Version(),
      .state = pin.state,
      .manifest = pin.manifest,
    };
  }
  store.RequireReadable();
  const auto& state = *store.VersionAt(Snapshot(), Walks()).state;
  return {
    .version = &state,
    .state = &state,
    .manifest = state.manifest.get(),
  };
}

std::shared_ptr<const IndexConfig> Writes::ConfigOf(
  duckdb::ClientContext& context, Store& store, catalog::Oid index) {
  const auto layout = [&] -> LayoutPtr {
    auto* w = FindStoreWrites(store);
    if (!w) {
      return store.VersionAt(Snapshot(), Walks()).state->layout;
    }
    {
      absl::ReaderMutexLock lock{&w->mutex};
      if (w->own_layout) {
        return w->layout;
      }
    }
    return EnsurePin(context, *w).state->layout;
  }();
  if (index == 0) {
    return layout->CommittedConfig();
  }
  const auto* own = FindIndex(layout->Committed(), index);
  return own ? own->config : nullptr;
}

const StoreVersion& Writes::PinnedVersion(duckdb::ClientContext& context,
                                          Store& store) {
  auto* w = FindStoreWrites(store);
  SDB_ENSURE(w, "table ", store.GetId(),
             ": deletes without the reader their positions come from");
  return EnsurePin(context, *w).Version();
}

StoreRead Writes::LatestView(duckdb::ClientContext& context, Store& store) {
  auto* w = FindStoreWrites(store);
  if (!w) {
    return store.Read({});
  }
  absl::MutexLock lock{&w->mutex};
  if (!LayoutOf(*w)->Committed().indexes.empty() &&
      w->changes.HasBufferedRows()) {
    FlushRows(context, *w);
  }
  return store.Read(w->Own());
}

bool Writes::HasOwnWrites(const Store& store) const {
  const auto* w = FindStoreWrites(store);
  if (!w) {
    return false;
  }
  absl::ReaderMutexLock lock{&w->mutex};
  return w->rewritten || HasOwn(w->Own());
}

std::optional<Tick> Writes::DataTick(const Store& store) {
  if (HasOwnWrites(store)) {
    return std::nullopt;
  }
  return store.VersionAt(Snapshot(), Walks()).state->written;
}

std::optional<Tick> Writes::SegmentsTick(const Store& store) {
  if (HasOwnWrites(store)) {
    return std::nullopt;
  }
  return store.VersionAt(Snapshot(), Walks()).state->arranged;
}

void Writes::ResetPins(bool all) noexcept {
  absl::MutexLock lock{&_mutex};
  for (auto& [_, w] : _writes) {
    if (all || (w.pin && w.pin->revision != w.revision)) {
      ResetPin(w);
    }
  }
}

catalog::ObjectPtr Writes::TableOf(const StoreWrites& w) const {
  return _transaction.Newest(w.store->GetId());
}

void Writes::RegisterWriter(const std::shared_ptr<Store>& store,
                            const catalog::Object& table, bool makes_rows) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  if (!w.own_layout) {
    if (store->IsDropped()) {
      Lose(w);
    }
    AdoptLayout(w, store->CurrentLayout());
  }
  if (!makes_rows) {
    return;
  }
  if (!w.layout->HasColumnsOf(table.definition)) {
    Lose(w);
  }
  if (!absl::c_linear_search(w.definitions, table.definition)) {
    w.definitions.push_back(table.definition);
  }
}

LayoutPtr Writes::LayoutToWrite(const Store& store) const {
  if (const auto* w = FindStoreWrites(store)) {
    absl::ReaderMutexLock lock{&w->mutex};
    if (w->own_layout) {
      return w->layout;
    }
  }
  return store.CurrentLayout();
}

void Writes::AddOwnSegments(const std::shared_ptr<Store>& store,
                            std::unique_ptr<irs::SegmentSession> trx,
                            std::span<const irs::WrittenSegment> flushed,
                            const NumbersPtr& holds) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  irs::containers::ReserveMore(w.own_segments, flushed.size());
  for (const auto& segment : flushed) {
    w.own_segments.push_back({.written = segment, .holds = holds});
  }
  w.transactions.push_back(std::move(trx));
  ++w.revision;
}

void Writes::AddInlineRows(duckdb::ClientContext& context,
                           const std::shared_ptr<Store>& store,
                           std::span<const connector::ColumnId> column_ids,
                           std::unique_ptr<duckdb::ColumnDataCollection> rows,
                           uint64_t bytes, uint64_t flush_above) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  if (w.changes.HasBufferedRows() &&
      !absl::c_equal(w.changes.column_ids, column_ids)) {
    FlushRows(context, w);
  }
  w.changes.AppendInsertRows(std::move(rows), bytes, column_ids);
  ++w.revision;
  if (w.changes.bytes > flush_above ||
      w.changes.collection->Count() > irs::doc_limits::kMaxDocs) {
    FlushRows(context, w);
  }
}

void Writes::AddRemoval(duckdb::ClientContext& context,
                        const std::shared_ptr<Store>& store,
                        irs::DocRemovalBuilder&& positions) {
  const auto& reader = PinnedVersion(context, *store);
  auto removal =
    std::move(positions).Finish(reader.Segments(), irs::On(context));
  auto& w = EnsureStoreWrites(store);
  auto removed = RemovedKeysOf(context, w, reader, *removal);
  absl::MutexLock lock{&w.mutex};
  for (auto& keys : removed.keys) {
    const auto it =
      absl::c_find_if(w.removed_keys, [&](const StoreWrites::RemovedKeys& own) {
        return own.field == keys.field;
      });
    if (it == w.removed_keys.end()) {
      keys.complete = !w.removed_rows;
      w.removed_keys.push_back(std::move(keys));
    } else {
      absl::c_copy(keys.keys, std::back_inserter(it->keys));
    }
  }
  w.removed_heap.Move(removed.heap);
  w.removed_rows = true;
  ++w.revision;
  const auto flushed_rows = [&](uint64_t id) {
    return id > OwnRowsId(w.rows_generation);
  };
  if (absl::c_any_of(removal->groups, [&](const auto& group) {
        return flushed_rows(group.segment);
      })) {
    irs::containers::FlatHashMap<uint64_t, irs::DocumentMaskBuilder> mapped;
    for (const auto& group : removal->groups) {
      if (!flushed_rows(group.segment)) {
        mapped[group.segment].Merge(group.docs);
        continue;
      }
      irs::MapDocs(irs::MapsOf(w.own_maps, group.segment), group.docs,
                   [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                     return mapped[map.target];
                   });
    }
    auto translated = std::make_shared<irs::DocRemoval>();
    for (auto& [id, docs] : mapped) {
      if (!docs.Empty()) {
        translated->groups.push_back({.segment = id,
                                      .docs = std::move(docs).Finish(
                                        irs::DocumentMaskBuilder::kCanonical)});
      }
    }
    removal = std::move(translated);
  }
  if (!removal->groups.empty()) {
    AddTouched(w, Snapshot(), removal);
    w.changes.removals.push_back(std::move(removal));
  }
}

void Writes::AddPatches(const std::shared_ptr<Store>& store,
                        std::vector<SegmentPatch>&& patches) {
  auto& w = EnsureStoreWrites(store);
  std::vector<irs::DocumentMask> patched;
  patched.reserve(patches.size());
  for (const auto& patch : patches) {
    patched.push_back(PatchedDocs(patch));
  }
  absl::MutexLock lock{&w.mutex};
  ++w.revision;
  const auto rows_id = OwnRowsId(w.rows_generation);
  auto changed = std::make_shared<irs::DocRemoval>();
  changed->groups.reserve(patches.size());
  for (size_t p = 0; p != patches.size(); ++p) {
    auto& patch = patches[p];
    if (patch.segment < rows_id) {
      auto& group = changed->groups.emplace_back(irs::DocRemoval::Group{
        .segment = patch.segment,
        .docs = std::move(patched[p]),
      });
      if (patch.same_rows) {
        patch.rows = {
          std::shared_ptr<const irs::DocumentMask>{changed, &group.docs}};
      }
    }
    std::vector<SegmentPatch> added;
    added.push_back(std::move(patch));
    if (added.front().segment > rows_id) {
      CarrySegmentPatches(added, added.front().segment, w.own_maps);
    }
    MergeSegmentPatches(w.changes.patches, std::move(added));
  }
  if (!changed->groups.empty()) {
    AddTouched(w, Snapshot(), std::move(changed));
  }
}

void Writes::AddSearchTruncate(duckdb::ClientContext& context,
                               const std::shared_ptr<Store>& store) {
  auto& w = EnsureStoreWrites(store);
  const auto& visible = *EnsurePin(context, w).state;
  irs::DocRemovalBuilder all;
  const auto segments = visible.Segments();
  for (uint32_t i = 0; i < segments.size(); ++i) {
    const auto& segment = segments[i];
    auto& docs = all.Group(i);
    docs.AddRange(irs::doc_limits::kMin, segment.Docs());
    if (const auto* deleted = segment.Deleted()) {
      docs.Subtract(*deleted);
    }
  }
  auto removal = std::move(all).Finish(segments);
  absl::MutexLock lock{&w.mutex};
  w.transactions.clear();
  w.own_segments.clear();
  w.own_maps.clear();
  w.definitions.clear();
  w.unknown_rules.clear();
  w.checked_segments = 0;
  ++w.rows_generation;
  if (!removal->groups.empty()) {
    AddTouched(w, Snapshot(), removal);
  }
  w.changes.AppendTruncate(std::move(removal));
  ++w.revision;
}

void Writes::ReplaceRows(const std::shared_ptr<Store>& store) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  SDB_ASSERT(w.own_layout);
  ForgetRows(w);
  auto empty = std::make_shared<StoreVersion>();
  empty->layout = w.layout;
  empty->SealView();
  w.rewritten = std::move(empty);
  w.replaces_rows = true;
}

void Writes::Discard(const Store& store) {
  if (auto* w = FindStoreWrites(store)) {
    absl::MutexLock lock{&w->mutex};
    ForgetRows(*w);
    w->replaces_rows = false;
  }
}

void Writes::SetManifest(const std::shared_ptr<Store>& store,
                         std::shared_ptr<const FileManifest> manifest) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.manifest = std::move(manifest);
  ++w.revision;
  ResetPin(w);
}

void Writes::Rewritten(const std::shared_ptr<Store>& store,
                       std::shared_ptr<const StoreVersion> state) {
  auto& w = EnsureStoreWrites(store);
  bool first = false;
  {
    absl::MutexLock lock{&w.mutex};
    first = !w.rewritten;
    w.rewritten = std::move(state);
    ++w.revision;
    ResetPin(w);
  }
  if (first) {
    _transaction.ReleaseVersions(*store);
  }
}

void Writes::RewriteOwn(
  duckdb::ClientContext& context, Store& store,
  absl::FunctionRef<void(const irs::SegmentView&,
                         connector::SearchSinkInsertBaseImpl&)>
    feed) {
  auto* found = FindStoreWrites(store);
  if (!found) {
    return;
  }
  auto& w = *found;
  absl::MutexLock lock{&w.mutex};
  if (!w.changes.HasBufferedRows() && w.own_segments.empty()) {
    return;
  }
  std::vector<uint64_t> own{OwnRowsId(w.rows_generation)};
  irs::containers::ReserveMore(own, w.own_segments.size());
  for (const auto& segment : w.own_segments) {
    own.push_back(segment.written.segment->Id());
  }
  const auto read = store.Read(w.Own());
  const auto layout = store.CurrentLayout();
  auto trx = std::make_unique<irs::SegmentSession>(store.Session(*layout));
  {
    const auto sink = connector::MakeTableSink(*trx, *layout, context);
    for (const auto& sub : read.Version().Segments()) {
      if (absl::c_linear_search(own, sub.Id())) {
        feed(sub, *sink);
      }
    }
  }
  const auto flushed = trx->Flush(/*sync=*/true);
  w.own_segments.clear();
  for (const auto& segment : flushed) {
    w.own_segments.push_back({.written = segment, .holds = layout->Holds()});
  }
  w.transactions.clear();
  w.transactions.push_back(std::move(trx));
  w.own_maps.clear();
  TakeRemovals(
    w.changes.removals,
    [&](uint64_t segment) { return absl::c_linear_search(own, segment); },
    [](const irs::DocumentMask&) {});
  std::erase_if(w.changes.patches, [&](const SegmentPatch& patch) {
    return absl::c_linear_search(own, patch.segment);
  });
  w.changes.ClearBufferedRows();
  w.changes.column_ids.clear();
  ++w.rows_generation;
  ++w.revision;
  ForgetKeys(w);
  ResetPin(w);
}

void Writes::TakePatches(
  duckdb::ClientContext& context, Store& store,
  absl::FunctionRef<bool(const SegmentPatch&)> take,
  absl::FunctionRef<void(const StoreVersion&, size_t, const irs::DocumentMask&)>
    feed) {
  auto* w = FindStoreWrites(store);
  if (!w) {
    return;
  }
  const auto& pin = EnsurePin(context, *w);
  std::vector<SegmentPatch> taken;
  {
    absl::MutexLock lock{&w->mutex};
    auto& patches = w->changes.patches;
    const auto kept =
      absl::c_stable_partition(patches, [&](const SegmentPatch& patch) {
        return Owned(*w, patch.segment) || !take(patch);
      });
    taken.assign(std::make_move_iterator(kept),
                 std::make_move_iterator(patches.end()));
    patches.erase(kept, patches.end());
  }
  const auto segments = pin.Version().Segments();
  const auto id_at = [&](size_t index) { return segments[index].Id(); };
  for (const auto& patch : ResolvePatches(*pin.state, std::move(taken))) {
    size_t index = 0;
    for (; id_at(index) != patch.segment; ++index) {
      SDB_ASSERT(index + 1 < segments.size());
    }
    feed(pin.Version(), index, PatchedDocs(patch));
  }
}

void Writes::Relayout(const std::shared_ptr<Store>& store, LayoutPtr layout) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  for (const auto rule : UnknownRules(w, *store->CurrentLayout())) {
    if (!absl::c_linear_search(w.unknown_rules, rule)) {
      w.unknown_rules.push_back(rule);
    }
  }
  if (!w.definitions.empty()) {
    w.definitions.assign(1, layout->Definition());
  }
  AdoptLayout(w, std::move(layout));
  w.own_layout = true;
}

void Writes::CheckTouched(const StoreWrites& w,
                          std::span<const StoreWrites::TouchedRows> touched) {
  for (const auto& [snapshot, rows] : touched) {
    for (const auto& removal : rows) {
      if (const auto tick = w.store->Conflict(*removal, snapshot)) {
        WaitFor(tick);
        catalog::ThrowConcurrentUpdate();
      }
    }
  }
}

void Writes::CheckConflicts(const Store& store) {
  if (const auto* w = FindStoreWrites(store)) {
    absl::MutexLock lock{&w->mutex};
    if (!w->touched.empty() && w->touched.back().snapshot == Snapshot()) {
      CheckTouched(*w, std::span{w->touched}.last(1));
    }
  }
}

bool Writes::Truncates(const Store& store) const {
  const auto* w = FindStoreWrites(store);
  return w && w->changes.truncate;
}

void Writes::RequireAlone(const Store& store) {
  FindStoreWrites(store)->alone = true;
}

bool Writes::HasChanges() const {
  return absl::c_any_of(_writes, [](const auto& entry) {
    return entry.second.HasChanges() || entry.second.HasVerified();
  });
}

bool Writes::WritesRows(const Store& store) const {
  const auto* w = FindStoreWrites(store);
  return w && w->prepared;
}

void Writes::Pack(duckdb::ClientContext& context, StoreWrites& w) {
  auto& store = *w.store;
  auto& changes = w.changes;
  const bool is_table = w.layout->IsTable();
  if (!w.prepared && (changes.HasBufferedRows() || !changes.removals.empty())) {
    SDB_IF_FAILURE("search_feed_pending_fails") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
  }
  if (!w.prepared && !is_table) {
    SDB_IF_FAILURE("Search::FailOnCommit") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("debug failure point"));
    }
  }
  if (changes.HasBufferedRows() && store.OverBudget()) {
    FlushRows(context, w);
  }
  const auto parallel = irs::On(context);
  const bool logged = store.IsDurable();
  auto layout = LayoutOf(w);
  if (changes.HasBufferedRows()) {
    const auto rows_id = OwnRowsId(w.rows_generation);
    w.packed_removed = TakeRowRemovals(changes.removals, rows_id);
    w.packed_rows = std::move(changes.collection);
    w.piece_id = irs::NextSegmentId(*catalog::SegmentIds());
    changes.ClearBufferedRows();
    const auto chunks = BuildPiece(context, w, *layout);
    if (logged) {
      w.logged.columns = changes.column_ids;
      w.logged.chunks = chunks;
      w.logged.scan = [rows = w.packed_rows,
                       removed = w.packed_removed](ChunkVisit visit) {
        ForEachLiveChunk(*rows, removed.get(), visit);
      };
      PackRows(w.logged, kLogFrameBytes, parallel);
    }
    const auto docs =
      w.piece.written.segment ? w.piece.written.segment->Docs() : 0;
    const std::array<irs::DocMap, 1> sealed{irs::DocMap{
      .source = rows_id,
      .target = w.piece_id,
      .mask = w.packed_removed,
      .rank_end = docs,
    }};
    CarrySegmentPatches(changes.patches, rows_id, sealed);
  } else if (w.piece.written.segment && !layout->Complete(w.piece.holds)) {
    BuildPiece(context, w, *layout);
  }
  AdoptLayout(w, std::move(layout));
  if (w.prepared) {
    return;
  }
  parallel(changes.patches.size(),
           [&](size_t p) { UniteRows(changes.patches[p]); });
  if (logged) {
    PackPatches(changes.patches, kLogFrameBytes, parallel);
  }
  if (!w.own_segments.empty()) {
    store.SyncSegments();
  }
  w.buffered_keys.Clear();
  w.prepared = true;
}

void Writes::CheckNewRules(duckdb::ClientContext& context, StoreWrites& w) {
  auto rules = UnknownRules(w, *w.layout);
  if (rules.empty()) {
    return;
  }
  const auto table = TableOf(w);
  if (!table) {
    Lose(w);
  }
  const auto read = w.store->Read(w.Own());
  read.Version().Open();
  CheckRules(context, *table, rules, OwnRows(w, read.Version()),
             RuleCheck::WrittenRows);
  absl::c_copy(rules, std::back_inserter(w.checked_rules));
}

void Writes::Prepare(duckdb::ClientContext& context) {
  CheckStatement(context);
  for (const auto& [_, w] : _writes) {
    CheckTouched(w, w.touched);
  }
  for (auto& [_, w] : _writes) {
    if (w.HasChanges()) {
      Pack(context, w);
    }
  }
  for (auto& [_, w] : _writes) {
    if (w.prepared) {
      CheckLayout(w);
      CheckNewRules(context, w);
      CatchUpKeys(context, w);
      SDB_PARK_ONCE_ON_FAILURE("search_commit_prepared");
    }
    CatchUpVerified(context, w, /*last=*/false);
  }
}

void Writes::AddLocked(StoresByOid& stores) const {
  const auto add = [&](const std::shared_ptr<Store>& store) {
    stores.try_emplace(store->GetId(), store);
  };
  for (const auto& [_, w] : _writes) {
    if (w.prepared || w.HasVerified()) {
      add(w.store);
    }
    if (w.prepared && (w.removed_rows || w.changes.truncate)) {
      for (const auto& key : Referencing(w.store->GetId())) {
        add(std::static_pointer_cast<Store>(key.table->running));
      }
    }
    for (const auto& verified : w.verified_references) {
      if (const auto parent =
            _transaction.Newest(verified.spec.referenced_table)) {
        add(std::static_pointer_cast<Store>(parent->running));
      }
    }
  }
}

void Writes::CheckLayout(const StoreWrites& w) {
  const auto& layout = *w.layout;
  if (w.store->IsDropped() ||
      !absl::c_all_of(w.definitions,
                      [&](const auto& definition) {
                        return layout.HasColumnsOf(definition);
                      }) ||
      !absl::c_all_of(w.own_segments,
                      [&](const HeldSegment& segment) {
                        return layout.Complete(segment.holds);
                      }) ||
      absl::c_any_of(w.changes.patches, [&](const SegmentPatch& patch) {
        return absl::c_any_of(patch.fields, [&](const irs::FieldPatch& field) {
          return layout.ReadsColumn(field.field);
        });
      })) {
    Lose(w);
  }
}

bool Writes::Validate(duckdb::ClientContext& context,
                      const LayoutsByOid& layouts) {
  for (auto& [store, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    const auto next = layouts.find(store->GetId());
    AdoptLayout(w,
                next == layouts.end() ? store->CurrentLayout() : next->second);
    CheckLayout(w);
    if ((w.piece.written.segment && !w.layout->Complete(w.piece.holds)) ||
        !UnknownRules(w, *w.layout).empty()) {
      return false;
    }
  }
  for (auto& [store, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    SDB_PARK_ONCE_ON_FAILURE("search_commit_validated");
    if (w.alone && store->State()->written > Snapshot()) {
      Lose(w);
    }
    CheckTouched(w, w.touched);
    for (auto& removal : w.changes.removals) {
      removal = store->Resolve(removal);
    }
    if (!w.changes.patches.empty()) {
      w.changes.patches = store->Resolve(std::move(w.changes.patches));
      if (store->IsDurable()) {
        PackPatches(w.changes.patches, kLogFrameBytes, irs::On(context));
      }
    }
  }
  for (auto& [_, w] : _writes) {
    if (w.prepared) {
      CatchUpKeys(context, w);
    }
    CatchUpVerified(context, w, /*last=*/true);
  }
  return true;
}

std::vector<LogSection> Writes::TakeLog() {
  std::vector<LogSection> sections;
  for (auto& [store, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    w.commit = StoreCommit{
      .piece = std::move(w.piece),
      .segments = std::move(w.own_segments),
      .removals = std::move(w.changes.removals),
      .patches = std::move(w.changes.patches),
      .manifest = std::move(w.manifest),
      .replaces_rows = w.replaces_rows,
    };
    if (store->IsDurable()) {
      sections.push_back({
        .relation = store->GetId(),
        .delta = store->CommitDelta(w.commit, std::move(w.logged)),
      });
    }
  }
  return sections;
}

void Writes::Apply(duckdb::ClientContext& context, Tick tick) {
  for (auto& [_, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    const bool added = !w.commit.segments.empty();
    SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_apply");
    if (w.store->Apply(context, tick, std::move(w.commit))) {
      QueueReleaseCleanup(w.store, tick);
    }
    if (added) {
      w.store->NudgeCompaction();
    }
    w.transactions.clear();
  }
}

void Writes::Finish() noexcept {
  for (auto& [_, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_before_build_truncate");
    SDB_WAIT_ON_FAILURE("pause_search_commit_after_irs");
    if (!w.layout->IsTable()) {
      SDB_IF_FAILURE("Search::CrashAfterCommit") { SDB_IMMEDIATE_ABORT(); }
    }
    w.store->PiecesAdded();
  }
}

void Writes::Abort() noexcept {
  for (auto& [_, w] : _writes) {
    w.piece = {};
    w.transactions.clear();
  }
  _listed.store(nullptr, std::memory_order_relaxed);
  _writes.clear();
}

}  // namespace sdb::search
