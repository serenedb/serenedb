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

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <functional>
#include <iterator>
#include <ranges>
#include <utility>

#include "iresearch/formats/column/hot_reader.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/size.hpp"
#include "server/catalog/transactions.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/storage/store.hpp"
#include "server/storage/table_changes.hpp"
#include "server/storage/version_chain_impl.hpp"

namespace sdb::search {
namespace {

using Entries = irs::TrackedVector<std::shared_ptr<const StoreEntry>>;

size_t PieceTier(uint32_t docs) noexcept {
  SDB_ASSERT(docs != 0);
  return (std::bit_width(docs) - 1) / kPieceTierBits;
}

bool Adjacent(const StoreEntry& lhs, const StoreEntry& rhs) noexcept {
  return lhs.first + lhs.Docs() == rhs.first;
}

bool Mergeable(const StoreEntry& piece, uint32_t docs_max) noexcept {
  return piece.Docs() < docs_max / (2 * kPieceFanIn);
}

class PieceRuns {
 public:
  explicit PieceRuns(uint32_t docs_max) noexcept : _docs_max{docs_max} {}

  bool Next(const StoreEntry& piece) noexcept {
    const auto* previous = std::exchange(_previous, &piece);
    if (!previous || !Adjacent(*previous, piece) ||
        !Mergeable(*previous, _docs_max) || !Mergeable(piece, _docs_max)) {
      _same = 1;
      return false;
    }
    const auto tier = PieceTier(piece.Docs());
    const auto before = PieceTier(previous->Docs());
    if (tier > before) {
      return true;
    }
    _same = tier == before ? _same + 1 : 1;
    return _same == kPieceFanIn;
  }

 private:
  const StoreEntry* _previous = nullptr;
  uint32_t _same = 0;
  uint32_t _docs_max;
};

const StoreEntry* FindEntry(const StoreVersion& state, uint64_t id) noexcept {
  return irs::FindIf(state.entries,
                     [&](const auto& entry) { return entry->Id() == id; });
}

using EntryIds = absl::InlinedVector<uint64_t, 4>;

class EntryPositions {
 public:
  EntryPositions(const Entries& entries, EntryIds ids)
    : _entries{entries}, _ids{std::move(ids)} {
    absl::c_sort(_ids);
    _ids.erase(std::unique(_ids.begin(), _ids.end()), _ids.end());
    _at.assign(_ids.size(), _entries.size());
    for (size_t i = 0, left = _ids.size(); left != 0 && i != _entries.size();
         ++i) {
      const auto id = _entries[i]->Id();
      const auto it = absl::c_lower_bound(_ids, id);
      if (it != _ids.end() && *it == id) {
        _at[static_cast<size_t>(it - _ids.begin())] = i;
        --left;
      }
    }
  }

  size_t operator[](uint64_t id) const noexcept {
    const auto it = absl::c_lower_bound(_ids, id);
    return it != _ids.end() && *it == id
             ? _at[static_cast<size_t>(it - _ids.begin())]
             : _entries.size();
  }
  const StoreEntry* Find(uint64_t id) const noexcept {
    const auto i = (*this)[id];
    return i == _entries.size() ? nullptr : _entries[i].get();
  }

 private:
  const Entries& _entries;
  EntryIds _ids;
  absl::InlinedVector<size_t, 4> _at;
};

const MovedSegment* FindMoved(const StoreVersion& state, uint64_t id) noexcept {
  if (!state.moved) {
    return nullptr;
  }
  return irs::FindIn(*state.moved, id);
}

void SetDeletes(StoreEntry& entry, irs::DocumentMask&& mask) {
  entry.deleted = std::make_shared<const irs::DocumentMask>(std::move(mask));
  entry.deleted_bytes = entry.deleted->ByteSize();
}

void AddDeletes(StoreEntry& entry, const irs::DocumentMask& docs,
                irs::Parallel parallel) {
  SetDeletes(entry, entry.deleted
                      ? irs::DocumentMask::Union(entry.deleted, docs, parallel)
                      : irs::DocumentMaskBuilder{docs}.Finish());
}

bool Dead(const StoreEntry& entry) noexcept {
  return entry.deleted && entry.deleted->Count() >= entry.Docs();
}

bool Leave(StoreVersion& state, Tick tick, const auto& leaves) {
  std::shared_ptr<MovedSegments> moved;
  std::shared_ptr<const MovedSegment> deleted;
  std::erase_if(state.entries, [&](const auto& entry) {
    if (!leaves(*entry)) {
      return false;
    }
    if (!moved) {
      moved = state.moved ? std::make_shared<MovedSegments>(*state.moved)
                          : std::make_shared<MovedSegments>();
      deleted =
        std::make_shared<const MovedSegment>(MovedSegment{.tick = tick});
    }
    moved->insert_or_assign(entry->Id(), deleted);
    return true;
  });
  if (!moved) {
    return false;
  }
  state.moved = std::move(moved);
  return true;
}

std::shared_ptr<const irs::DocumentMask> Masked(
  irs::DocumentMaskBuilder&& mask) {
  if (mask.Empty()) {
    return nullptr;
  }
  return std::make_shared<const irs::DocumentMask>(std::move(mask).Finish());
}

std::shared_ptr<const irs::Segment> OwnRowsSegment(
  uint64_t id, const duckdb::ColumnDataCollection& rows,
  std::span<const irs::field_id> columns) {
  const auto& types = rows.Types();
  const auto chunks = rows.ChunkCount();
  std::vector<irs::StagedColumn> staged;
  staged.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    staged.push_back(irs::StagedColumn{.id = columns[i], .type = types[i]});
    staged.back().chunks.reserve(chunks);
  }
  duckdb::ColumnDataScanState scan;
  rows.InitializeScan(scan,
                      duckdb::ColumnDataScanProperties::DISALLOW_ZERO_COPY);
  for (duckdb::idx_t c = 0; c < chunks; ++c) {
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types,
                     std::min<duckdb::idx_t>(rows.Count() - scan.next_row_index,
                                             STANDARD_VECTOR_SIZE));
    rows.Scan(scan, chunk);
    const auto count = chunk.size();
    for (size_t i = 0; i < staged.size(); ++i) {
      staged[i].chunks.emplace_back(std::move(chunk.data[i]), count);
    }
  }
  std::vector<std::unique_ptr<irs::ColumnReader>> readers;
  readers.reserve(staged.size());
  for (auto& column : staged) {
    readers.push_back(irs::HotColumnReader::Make(std::move(column), nullptr));
  }
  return std::make_shared<const irs::Segment>(
    id, static_cast<uint32_t>(rows.Count()), 0,
    std::make_shared<const irs::SegmentReader>(std::move(readers)));
}

using Mapped = irs::TrackedFlatHashMap<uint64_t, irs::DocumentMaskBuilder>;

size_t MergeFrom(const auto& runs, const auto& count) noexcept {
  auto first = runs.size();
  for (size_t size = 1; first && count(runs[first - 1]) == size; size *= 2) {
    --first;
  }
  return first;
}

void Follow(const StoreVersion& state, uint64_t id,
            const irs::DocumentMask& docs, Mapped& out) {
  const auto* moved = FindMoved(state, id);
  SDB_ASSERT(!moved || !FindEntry(state, id));
  if (!moved) {
    out[id].Merge(docs);
    return;
  }
  Mapped mapped;
  irs::MapDocs(moved->maps, docs,
               [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                 return mapped[map.target];
               });
  for (auto& [target, builder] : mapped) {
    Follow(state, target, std::move(builder).Finish(), out);
  }
}

Mapped FollowRemovals(const StoreVersion& state,
                      std::span<const RemovalRun> removals) {
  Mapped removed;
  for (const auto& run : removals) {
    for (const auto& group : run.rows->groups) {
      Follow(state, group.segment, group.docs, removed);
    }
  }
  return removed;
}

bool PatchedAfter(const StoreEntry& entry, const irs::DocumentMask& docs,
                  Tick snapshot) {
  const auto first = docs.Min();
  const auto last = docs.Max();
  return !entry.patched.VisitAfter(snapshot, [&](const PatchedRows& rows) {
    return !rows.Intersects(docs, first, last);
  });
}

bool Conflicting(const StoreVersion& state, const StoreEntry* entry,
                 uint64_t id, const irs::DocumentMask& docs, Tick snapshot) {
  if (entry) {
    return (entry->deleted && docs.Intersects(*entry->deleted)) ||
           PatchedAfter(*entry, docs, snapshot);
  }
  const auto* moved = FindMoved(state, id);
  if (!moved) {
    return false;
  }
  if (moved->maps.empty()) {
    return true;
  }
  if (const auto& mask = moved->maps.front().mask;
      mask && docs.Intersects(*mask)) {
    return true;
  }
  Mapped mapped;
  irs::MapDocs(moved->maps, docs,
               [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                 return mapped[map.target];
               });
  for (auto& [target, builder] : mapped) {
    if (Conflicting(state, FindEntry(state, target), target,
                    std::move(builder).Finish(), snapshot)) {
      return true;
    }
  }
  return false;
}

auto FieldPosition(auto& patches, irs::field_id field) noexcept {
  return absl::c_lower_bound(
    patches, field, [](const irs::FieldPatch& entry, irs::field_id id) {
      return entry.field < id;
    });
}

template<typename Merge>
void MergeFieldWith(irs::TrackedVector<irs::FieldPatch>& patches,
                    irs::field_id field, const Merge& merge) {
  const auto it = FieldPosition(patches, field);
  if (it != patches.end() && it->field == field) {
    it->patch = merge(it->patch.get());
  } else {
    patches.insert(it, {.field = field, .patch = merge(nullptr)});
  }
}

void MergeField(irs::TrackedVector<irs::FieldPatch>& fields,
                irs::field_id field, const duckdb::LogicalType& type,
                std::span<const uint64_t> rows, const duckdb::Vector& values) {
  MergeFieldWith(fields, field, [&](const irs::ColumnPatch* before) {
    return irs::ColumnPatch::Merge(before, type, rows, values);
  });
}

template<typename Emit>
void MapEntries(std::span<const irs::DocMap> maps,
                std::span<const uint64_t> rows, const duckdb::Vector& values,
                Emit&& emit) {
  irs::MapRows(
    maps, rows,
    [&](const irs::DocMap& map, std::span<const irs::MappedRow> mapped) {
      irs::TrackedVector<uint64_t> target_rows;
      target_rows.reserve(mapped.size());
      duckdb::SelectionVector sel{mapped.size()};
      for (size_t k = 0; k < mapped.size(); ++k) {
        target_rows.push_back(mapped[k].row);
        sel.set_index(k, mapped[k].index);
      }
      emit(map, std::span<const uint64_t>{target_rows},
           duckdb::Vector{values, sel, mapped.size()});
    });
}

void FollowPatch(const StoreVersion& state, uint64_t id, irs::field_id field,
                 const duckdb::LogicalType& type,
                 std::span<const uint64_t> rows, const duckdb::Vector& values,
                 irs::TrackedVector<SegmentPatch>& out) {
  const auto* moved = FindMoved(state, id);
  SDB_ASSERT(!moved || !FindEntry(state, id));
  if (!moved) {
    AddSegmentPatch(out, id, field, type, rows, values);
    return;
  }
  MapEntries(moved->maps, rows, values,
             [&](const irs::DocMap& map, std::span<const uint64_t> target_rows,
                 const duckdb::Vector& picked) {
               FollowPatch(state, map.target, field, type, target_rows, picked,
                           out);
             });
}

bool Current(const StoreVersion& state, const SegmentPatch& patch) {
  return !FindMoved(state, patch.segment);
}

bool PatchesCurrent(const StoreVersion& state,
                    std::span<const SegmentPatch> patches) {
  return absl::c_all_of(
    patches, [&](const SegmentPatch& patch) { return Current(state, patch); });
}

irs::TrackedVector<SegmentPatch> FollowPatches(
  const StoreVersion& state, irs::TrackedVector<SegmentPatch> patches) {
  irs::TrackedVector<SegmentPatch> result;
  irs::TrackedVector<SegmentPatch> next;
  for (auto& patch : patches) {
    next.clear();
    if (Current(state, patch)) {
      next.push_back(std::move(patch));
    } else {
      for (const auto& [field, column] : patch.fields) {
        const auto entries = column->GetEntries();
        FollowPatch(state, patch.segment, field, column->Type(), entries.rows,
                    entries.values, next);
      }
    }
    MergeSegmentPatches(result, std::move(next));
  }
  return result;
}

using CarriedPatches =
  absl::FunctionRef<irs::TrackedVector<irs::FieldPatch>&(uint64_t target)>;

void CarryPatch(const irs::FieldPatch& update,
                std::span<const irs::DocMap> maps, CarriedPatches out) {
  if (maps.empty() || update.patch->Count() == 0) {
    return;
  }
  const auto& first = maps.front();
  if (maps.size() == 1 && !first.mask && !first.targets &&
      first.rank_begin == 0 && first.base == 0 &&
      update.patch->NextRow(first.rank_end, UINT64_MAX) == UINT64_MAX) {
    MergePatches(out(first.target), {&update, 1});
    return;
  }
  const auto entries = update.patch->GetEntries();
  MapEntries(maps, entries.rows, entries.values,
             [&](const irs::DocMap& map, std::span<const uint64_t> target_rows,
                 const duckdb::Vector& picked) {
               MergeField(out(map.target), update.field, update.patch->Type(),
                          target_rows, picked);
             });
}

void ApplyPatches(StoreEntry& entry, std::span<const irs::FieldPatch> added,
                  irs::Parallel parallel) {
  irs::TrackedVector<irs::FieldPatch> fields;
  if (entry.patches) {
    fields.assign(entry.patches->Fields().begin(),
                  entry.patches->Fields().end());
  }
  MergePatches(fields, added, parallel);
  entry.patches =
    std::make_shared<const irs::SegmentPatches>(std::move(fields));
}

std::shared_ptr<StoreEntry> ReopenEntry(const StoreEntry& from) {
  auto entry = std::make_shared<StoreEntry>(from);
  entry->segment = from.segment->Reopen();
  if (from.patches) {
    entry->patches = from.patches->Unbound();
  }
  return entry;
}

std::shared_ptr<const irs::DocumentMask> RowsOf(const SegmentPatch& patch) {
  if (patch.rows.size() == 1) {
    return patch.rows.front();
  }
  return std::make_shared<const irs::DocumentMask>(PatchedDocs(patch));
}

const irs::ColumnPatch* FoldedPatch(std::span<const irs::FieldPatch> folded,
                                    irs::field_id field) noexcept {
  const auto it = FieldPosition(folded, field);
  return it != folded.end() && it->field == field ? it->patch.get() : nullptr;
}

bool DeletesAll(const irs::DocumentMask* deleted, const irs::DocumentMask& docs,
                irs::doc_id_t rows) {
  const uint32_t total = rows;
  auto count = docs.Count();
  if (deleted) {
    count += deleted->Count();
    if (count < total) {
      return false;
    }
    count -= deleted->AndCount(docs);
  }
  return count >= total;
}

uint64_t PlaceToStartFrom(const StoreVersion& state) {
  auto first = state.memory_end;
  for (const auto& entry : state.entries) {
    if (entry->piece) {
      first = std::min(first, entry->first);
    }
  }
  return first;
}

struct CommitPlaces {
  uint64_t first = 0;
  uint64_t segments = 0;
  uint64_t piece = 0;
  uint64_t end = 0;
  bool insertion_order = false;
};

CommitPlaces PlaceCommit(const StoreVersion& state, const StoreCommit& commit) {
  const auto* piece = commit.piece.written.segment.get();
  CommitPlaces places{
    .segments = state.memory_end,
    .piece = state.memory_end,
    .insertion_order =
      (state.insertion_order && !commit.replaces_rows) ||
      (commit.insertion_order && (piece || !commit.segments.empty())),
  };
  if (places.insertion_order) {
    if (commit.replaces_rows) {
      places.first = state.memory_end;
    } else if (state.insertion_order) {
      places.first = state.first_place;
    } else {
      places.first = PlaceToStartFrom(state);
      for (const auto& entry : state.entries) {
        places.segments += entry->piece ? 0 : entry->Docs();
      }
    }
    places.piece = places.segments;
    for (const auto& segment : commit.segments) {
      places.piece += segment.written.segment->Docs();
    }
  }
  places.end = places.piece + (piece ? piece->Docs() : 0);
  return places;
}

std::shared_ptr<const RowRuns> RunsFrom(uint64_t place,
                                        std::span<const RowRun> runs) {
  RowRuns placed{runs.begin(), runs.end()};
  for (auto& run : placed) {
    run.place += place;
  }
  return std::make_shared<const RowRuns>(std::move(placed));
}

void KeepInsertionOrder(StoreVersion& state) {
  const auto put = [](std::shared_ptr<const StoreEntry>& entry,
                      uint64_t place) {
    auto placed = std::make_shared<StoreEntry>(*entry);
    placed->runs = OneRun(place);
    entry = std::move(placed);
  };
  state.first_place = PlaceToStartFrom(state);
  std::vector<std::shared_ptr<const StoreEntry>*> segments;
  segments.reserve(state.entries.size());
  for (auto& entry : state.entries) {
    if (entry->piece) {
      put(entry, entry->first);
    } else {
      segments.push_back(&entry);
    }
  }
  absl::c_sort(segments, [](const auto* lhs, const auto* rhs) {
    return (*lhs)->Id() < (*rhs)->Id();
  });
  for (auto* entry : segments) {
    put(*entry, state.memory_end);
    state.memory_end += (*entry)->Docs();
  }
  state.insertion_order = true;
}

struct CarriedRun {
  uint64_t target = 0;
  uint64_t row = 0;
  uint64_t rows = 0;
  uint64_t place = 0;
};

void CarryRuns(const StoreEntry& source, std::span<const irs::DocMap> maps,
               irs::TrackedVector<CarriedRun>& carried) {
  const auto* mask = maps.front().mask.get();
  auto map = maps.begin();
  uint64_t first = 0;
  ForEachRun(*source.runs, source.Docs(),
             [&](uint64_t begin, uint64_t end, uint64_t place) {
               const auto last = first + (end - begin) -
                                 (mask ? mask->CountInRange(begin, end) : 0);
               for (; map != maps.end() && map->rank_begin < last; ++map) {
                 const auto from = std::max<uint64_t>(first, map->rank_begin);
                 const auto to = std::min<uint64_t>(last, map->rank_end);
                 if (from < to) {
                   carried.push_back({
                     .target = map->target,
                     .row = irs::TargetOf(*map, static_cast<uint32_t>(from)),
                     .rows = to - from,
                     .place = place + (from - first),
                   });
                 }
                 if (map->rank_end > last) {
                   break;
                 }
               }
               first = last;
             });
}

irs::TrackedFlatHashMap<uint64_t, RowRuns> JoinRuns(
  const StoreVersion& state, std::span<const uint64_t> replaced,
  irs::TrackedVector<CarriedRun> carried) {
  const auto by_place = [](const CarriedRun& lhs, const CarriedRun& rhs) {
    return lhs.place < rhs.place;
  };
  const auto follows = [](const CarriedRun& before, const CarriedRun& run) {
    return before.rows != 0 && before.target == run.target &&
           before.row + before.rows == run.row;
  };
  absl::c_sort(carried, by_place);
  const auto gap = absl::c_adjacent_find(
    carried, [&](const CarriedRun& before, const CarriedRun& run) {
      return follows(before, run) && before.place + before.rows != run.place;
    });
  if (gap != carried.end()) {
    const irs::TrackedFlatHashSet<uint64_t> gone{replaced.begin(),
                                                 replaced.end()};
    for (const auto& entry : state.entries) {
      if (gone.contains(entry->Id())) {
        continue;
      }
      irs::containers::ReserveMore(carried, entry->runs->size());
      for (const auto& run : *entry->runs) {
        carried.push_back({.place = run.place});
      }
    }
    absl::c_sort(carried, by_place);
  }
  irs::TrackedFlatHashMap<uint64_t, RowRuns> joined;
  for (size_t i = 0; i != carried.size(); ++i) {
    const auto& run = carried[i];
    if (run.rows != 0 && (i == 0 || !follows(carried[i - 1], run))) {
      joined[run.target].push_back({.row = run.row, .place = run.place});
    }
  }
  for (auto& [_, runs] : joined) {
    absl::c_sort(runs, [](const RowRun& lhs, const RowRun& rhs) {
      return lhs.row < rhs.row;
    });
  }
  return joined;
}

}  // namespace

void PatchHistory::Add(Tick tick,
                       std::shared_ptr<const irs::DocumentMask> rows) {
  SDB_ASSERT(_runs.empty() || _runs.back()->back().tick < tick);
  const auto first =
    MergeFrom(_runs, [](const auto& run) { return run->size(); });
  auto run = std::make_shared<Run>();
  run->reserve(size_t{1} << (_runs.size() - first));
  for (size_t i = first; i != _runs.size(); ++i) {
    const auto& part = *_runs[i];
    run->insert(run->end(), part.begin(), part.end());
  }
  run->emplace_back(tick, std::move(rows));
  _runs.erase(_runs.begin() + first, _runs.end());
  _runs.push_back(std::move(run));
}

void PatchHistory::ForgetSettled(Tick oldest) {
  if (!Settled(oldest)) {
    return;
  }
  const auto active = absl::c_find_if(
    _runs, [&](const auto& run) { return run->back().tick > oldest; });
  _runs.erase(_runs.begin(), active);
  if (!Settled(oldest)) {
    return;
  }
  auto partial = std::move(_runs.front());
  _runs.erase(_runs.begin());
  const auto first = absl::c_upper_bound(
    *partial, oldest,
    [](Tick tick, const PatchedRows& row) { return tick < row.tick; });
  std::span kept{first, partial->end()};
  while (!kept.empty()) {
    const auto tail = kept.last(std::bit_floor(kept.size()));
    _runs.insert(_runs.begin(),
                 std::make_shared<const Run>(tail.begin(), tail.end()));
    kept = kept.first(kept.size() - tail.size());
  }
}

std::shared_ptr<const irs::DocRemoval> FinishRemoval(Mapped&& mapped) {
  auto removal = std::make_shared<irs::DocRemoval>();
  removal->groups.reserve(mapped.size());
  for (auto& [id, docs] : mapped) {
    SDB_ASSERT(!docs.Empty());
    removal->groups.push_back({
      .segment = id,
      .docs = std::move(docs).Finish(irs::DocumentMaskBuilder::kCanonical),
    });
  }
  return removal;
}

void AppendRemoval(irs::TrackedVector<RemovalRun>& removals,
                   std::shared_ptr<const irs::DocRemoval> rows) {
  const auto first =
    MergeFrom(removals, [](const auto& run) { return run.count; });
  removals.emplace_back(std::move(rows));
  UniteRemovals(removals, first);
}

void UniteRemovals(irs::TrackedVector<RemovalRun>& removals, size_t first) {
  if (removals.size() <= first + 1) {
    return;
  }
  Mapped mapped;
  size_t count = 0;
  for (const auto& run : std::span{removals}.subspan(first)) {
    count += run.count;
    for (const auto& group : run.rows->groups) {
      mapped[group.segment].Merge(group.docs);
    }
  }
  removals[first] = {.rows = FinishRemoval(std::move(mapped)), .count = count};
  removals.erase(removals.begin() + first + 1, removals.end());
}

const std::shared_ptr<const irs::Segment>& LocalTableChangesEntry::RowsSegment(
  uint64_t id) {
  SDB_ASSERT(HasBufferedRows());
  if (!row_segment) {
    row_segment = OwnRowsSegment(id, *collection, column_ids);
  }
  SDB_ASSERT(row_segment->Id() == id);
  return row_segment;
}

void MergePatches(irs::TrackedVector<irs::FieldPatch>& patches,
                  std::span<const irs::FieldPatch> added,
                  irs::Parallel parallel) {
  for (const auto& [field, patch] : added) {
    MergeFieldWith(patches, field, [&](const irs::ColumnPatch* before) {
      if (!before || before->SameRows(*patch)) {
        return patch;
      }
      return irs::ColumnPatch::Merge(before, *patch, parallel);
    });
  }
}

void SlicePatches(std::span<const irs::FieldPatch> patches, uint64_t first,
                  uint64_t end, irs::TrackedVector<irs::FieldPatch>& out) {
  for (const auto& [field, patch] : patches) {
    if (!patch->Overlaps(first, end)) {
      continue;
    }
    const auto entries = patch->GetEntries();
    const auto& rows = entries.rows;
    const auto begin = absl::c_lower_bound(rows, first) - rows.begin();
    const auto stop = absl::c_lower_bound(rows, end) - rows.begin();
    if (begin == stop) {
      continue;
    }
    irs::TrackedVector<uint64_t> sliced_rows;
    duckdb::SelectionVector sel{static_cast<duckdb::idx_t>(stop - begin)};
    sliced_rows.reserve(stop - begin);
    for (auto i = begin; i < stop; ++i) {
      sel.set_index(sliced_rows.size(), i);
      sliced_rows.push_back(rows[i] - first);
    }
    MergeField(out, field, patch->Type(), sliced_rows,
               duckdb::Vector{entries.values, sel, sliced_rows.size()});
  }
}

bool Empty(const StoreDelta& delta) noexcept {
  return delta.drop.empty() && delta.drop_memory == 0 && delta.add.empty() &&
         delta.rows.empty() && delta.segments.empty() && delta.pieces.empty() &&
         !delta.manifest && !delta.insertion_order && !delta.any_order;
}

void AddSegmentPatch(irs::TrackedVector<SegmentPatch>& patches,
                     uint64_t segment, irs::field_id field,
                     const duckdb::LogicalType& type,
                     std::span<const uint64_t> rows,
                     const duckdb::Vector& values) {
  auto it = absl::c_find_if(patches, [&](const SegmentPatch& patch) {
    return patch.segment == segment;
  });
  if (it == patches.end()) {
    it = patches.insert(patches.end(), SegmentPatch{.segment = segment});
  }
  MergeField(it->fields, field, type, rows, values);
}

void SegmentPatchBuilder::Add(
  uint64_t segment, std::span<const uint64_t> rows,
  absl::FunctionRef<duckdb::Vector(size_t column)> values) {
  SDB_ASSERT(!_columns.empty());
  if (_last >= _segments.size() || _segments[_last].segment != segment) {
    const auto it = absl::c_find_if(_segments, [&](const Segment& entry) {
      return entry.segment == segment;
    });
    _last = static_cast<size_t>(it - _segments.begin());
    if (it == _segments.end()) {
      auto& added = _segments.emplace_back(Segment{.segment = segment});
      added.columns.reserve(_columns.size());
      for (const auto& column : _columns) {
        added.columns.emplace_back(column.type);
      }
    }
  }
  auto& columns = _segments[_last].columns;
  for (size_t c = 0; c != columns.size(); ++c) {
    columns[c].Add(rows, values(c));
  }
}

irs::TrackedVector<SegmentPatch> SegmentPatchBuilder::Finish() && {
  irs::TrackedVector<SegmentPatch> patches;
  patches.reserve(_segments.size());
  for (auto& [segment, columns] : _segments) {
    auto& patch =
      patches.emplace_back(SegmentPatch{.segment = segment, .same_rows = true});
    patch.fields.reserve(columns.size());
    for (size_t c = 0; c != columns.size(); ++c) {
      patch.fields.push_back(
        {.field = _columns[c].field, .patch = std::move(columns[c]).Finish()});
    }
    absl::c_sort(patch.fields, [](const auto& lhs, const auto& rhs) {
      return lhs.field < rhs.field;
    });
  }
  _segments.clear();
  _last = 0;
  return patches;
}

void UniteRows(SegmentPatch& patch) {
  if (patch.rows.size() == 1) {
    return;
  }
  if (patch.rows.empty()) {
    patch.rows = {
      std::make_shared<const irs::DocumentMask>(PatchedDocs(patch))};
    return;
  }
  irs::DocumentMaskBuilder united;
  for (const auto& part : patch.rows) {
    united.Merge(*part);
  }
  patch.rows = {std::make_shared<const irs::DocumentMask>(
    std::move(united).Finish(irs::DocumentMaskBuilder::kCanonical))};
}

irs::DocumentMask PatchedDocs(const SegmentPatch& patch) {
  irs::DocumentMaskBuilder docs;
  for (const auto& [field, column] : patch.fields) {
    column->AddRows(docs);
    if (patch.same_rows) {
      break;
    }
  }
  return std::move(docs).Finish(irs::DocumentMaskBuilder::kCanonical);
}

irs::TrackedVector<SegmentPatch> ResolvePatches(
  const StoreVersion& state, irs::TrackedVector<SegmentPatch>&& patches) {
  if (PatchesCurrent(state, patches)) {
    return std::move(patches);
  }
  return FollowPatches(state, std::move(patches));
}

void MergeSegmentPatches(irs::TrackedVector<SegmentPatch>& into,
                         irs::TrackedVector<SegmentPatch>&& added) {
  for (auto& patch : added) {
    const auto it = absl::c_find_if(into, [&](const SegmentPatch& entry) {
      return entry.segment == patch.segment;
    });
    if (it == into.end()) {
      into.push_back(std::move(patch));
      continue;
    }
    it->same_rows = it->same_rows && patch.same_rows &&
                    absl::c_equal(it->fields, patch.fields,
                                  [](const auto& lhs, const auto& rhs) {
                                    return lhs.field == rhs.field;
                                  });
    if (it->same_rows && !it->rows.empty() && !patch.rows.empty()) {
      it->rows.append_range(std::views::as_rvalue(patch.rows));
    } else {
      it->rows.clear();
    }
    it->staged.clear();
    MergePatches(it->fields, patch.fields);
  }
}

void CarrySegmentPatches(irs::TrackedVector<SegmentPatch>& patches,
                         uint64_t source, std::span<const irs::DocMap> maps) {
  const auto it = absl::c_find_if(patches, [&](const SegmentPatch& entry) {
    return entry.segment == source;
  });
  if (it == patches.end()) {
    return;
  }
  const auto fields = std::move(it->fields);
  patches.erase(it);
  const auto source_maps = irs::MapsOf(maps, source);
  absl::btree_map<uint64_t, irs::TrackedVector<irs::FieldPatch>> by_target;
  for (const auto& field : fields) {
    CarryPatch(field, source_maps,
               [&](uint64_t target) -> auto& { return by_target[target]; });
  }
  irs::TrackedVector<SegmentPatch> carried;
  for (auto& [target, fields_of] : by_target) {
    SDB_ASSERT(!fields_of.empty());
    carried.push_back({.segment = target, .fields = std::move(fields_of)});
  }
  MergeSegmentPatches(patches, std::move(carried));
}

size_t VersionBytes(const StoreVersion& state) noexcept {
  return sizeof(StoreVersion) +
         state.entries.size() * sizeof(std::shared_ptr<const StoreEntry>);
}

LiveSegments::LiveSegments(std::shared_ptr<const StoreVersion> state,
                           std::span<const RemovalRun> removals)
  : _state{std::move(state)} {
  auto removed = FollowRemovals(*_state, removals);
  _removed.reserve(removed.size());
  for (auto& [id, docs] : removed) {
    _removed.emplace(id, std::move(docs).Finish());
  }
  const auto segments = _state->Segments();
  _segments.reserve(segments.size());
  for (const auto& segment : segments) {
    const auto removed = _removed.find(segment.Id());
    _segments.push_back({
      .segment = &segment,
      .removed = removed == _removed.end() ? nullptr : &removed->second,
    });
  }
  absl::c_sort(_segments, [](const Segment& lhs, const Segment& rhs) {
    return lhs.segment->Id() < rhs.segment->Id();
  });
}

const LiveSegments::Segment* LiveSegments::Find(uint64_t id) const noexcept {
  const auto it = absl::c_lower_bound(
    _segments, id,
    [](const Segment& live, uint64_t key) { return live.segment->Id() < key; });
  return it != _segments.end() && it->segment->Id() == id ? &*it : nullptr;
}

std::shared_ptr<const StoreVersion> Store::State() const {
  return _versions->Latest(catalog::Transactions::Get().SharedWalks());
}

void Store::Publish(std::shared_ptr<StoreVersion> state, Tick tick,
                    Tick arranged) {
  state->tick = tick;
  state->arranged = arranged;
  state->layout = LockedLayout();
  CountPieces(*state);
  state->Seal(Head().state.get());
  _versions->Publish(std::move(state), tick);
}

void Store::CountPieces(const StoreVersion& state) noexcept {
  uint64_t bytes = 0;
  uint64_t dirty = 0;
  irs::SortFootprint sort_footprint;
  PieceRuns runs{PieceDocsMax()};
  bool run = false;
  for (const auto& entry : state.entries) {
    uint64_t inline_bytes = entry->deleted_bytes;
    if (entry->patches) {
      for (const auto& patch : entry->patches->Fields()) {
        inline_bytes += patch.patch->Bytes();
      }
    }
    if (entry->Piece()) {
      bytes += entry->segment->Bytes() + inline_bytes;
      irs::AddSortFootprint(sort_footprint, entry->sort_footprint);
      run = runs.Next(*entry) || run;
    } else {
      dirty += inline_bytes;
    }
  }
  _piece_bytes.store(bytes + irs::PermutedMergeBytes(sort_footprint),
                     std::memory_order_relaxed);
  _dirty_bytes.store(dirty, std::memory_order_relaxed);
  _merge_run.store(run, std::memory_order_relaxed);
}

std::shared_ptr<StoreVersion> Store::SameEntries() const {
  return std::make_shared<StoreVersion>(*Head().state);
}

irs::WrittenSegment Store::OpenSegment(const irs::SegmentEntry& segment) const {
  irs::WrittenSegment opened;
  opened.segment = std::make_shared<const irs::Segment>(_segments, segment);
  return opened;
}

std::unique_ptr<const StoreVersion> Store::View(const StoreVersion& state,
                                                const OwnWrites& own) const {
  SDB_ASSERT(HasOwn(own));
  return Build(state, own, Scope::All);
}

StoreRead Store::Read(const OwnWrites& own) const {
  StoreRead read{.state = State()};
  if (HasOwn(own)) {
    read.own = Build(*read.state, own, Scope::All);
  }
  return read;
}

std::unique_ptr<const StoreVersion> Store::Build(const StoreVersion& state,
                                                 const OwnWrites& own,
                                                 Scope scope) const {
  auto own_removed = FollowRemovals(state, own.removals);
  const auto with_own =
    [&](uint64_t id, const std::shared_ptr<const irs::DocumentMask>& deleted)
    -> std::shared_ptr<const irs::DocumentMask> {
    const auto own_it = own_removed.find(id);
    if (own_it == own_removed.end()) {
      return deleted;
    }
    if (deleted) {
      return std::make_shared<const irs::DocumentMask>(
        irs::DocumentMask::Union(deleted, std::move(own_it->second).Finish()));
    }
    return Masked(std::move(own_it->second));
  };
  irs::TrackedVector<SegmentPatch> followed;
  auto own_patches = own.patches;
  if (!PatchesCurrent(state, own_patches)) {
    followed = FollowPatches(state, {own_patches.begin(), own_patches.end()});
    own_patches = followed;
  }
  const auto with_patches =
    [&](uint64_t id,
        const std::shared_ptr<const irs::SegmentPatches>& committed)
    -> std::shared_ptr<const irs::SegmentPatches> {
    const auto it = absl::c_find_if(
      own_patches,
      [&](const SegmentPatch& patch) { return patch.segment == id; });
    if (it == own_patches.end()) {
      return committed;
    }
    irs::TrackedVector<irs::FieldPatch> fields;
    if (committed) {
      fields.assign(committed->Fields().begin(), committed->Fields().end());
    }
    MergePatches(fields, it->fields);
    return std::make_shared<const irs::SegmentPatches>(std::move(fields));
  };
  auto view = std::make_unique<StoreVersion>();
  view->moved = state.moved;
  view->layout = state.layout;
  view->manifest = state.manifest;
  view->tick = state.tick;
  view->written = state.written;
  view->arranged = state.arranged;
  view->memory_end = state.memory_end;
  view->first_place = state.first_place;
  view->insertion_order = state.insertion_order;
  view->entries.reserve(state.entries.size() + own.segments.size() + 2);
  for (const auto& entry : state.entries) {
    if (scope == Scope::Cold && entry->Piece()) {
      continue;
    }
    auto deleted = with_own(entry->Id(), entry->deleted);
    auto patches = with_patches(entry->Id(), entry->patches);
    if (deleted == entry->deleted && patches == entry->patches) {
      view->entries.push_back(entry);
      continue;
    }
    auto changed = std::make_shared<StoreEntry>(*entry);
    changed->deleted = std::move(deleted);
    changed->patches = std::move(patches);
    view->entries.push_back(std::move(changed));
  }
  if (own.insertion_order && !view->insertion_order &&
      (own.rows || own.piece || !own.segments.empty())) {
    KeepInsertionOrder(*view);
  }
  const auto add_own =
    [&](std::shared_ptr<const irs::Segment> segment,
        const std::shared_ptr<const irs::DocumentMask>& deleted,
        std::span<const RowRun> runs) {
      auto entry = std::make_shared<StoreEntry>();
      entry->deleted = with_own(segment->Id(), deleted);
      entry->patches = with_patches(segment->Id(), nullptr);
      entry->segment = std::move(segment);
      if (view->insertion_order) {
        entry->runs = RunsFrom(view->memory_end, runs);
      }
      view->entries.push_back(std::move(entry));
    };
  RowRun behind;
  for (const auto& [segment, _, runs] : own.segments) {
    add_own(segment.segment, segment.deleted, runs);
    behind.place += segment.segment->Docs();
  }
  if (own.piece) {
    add_own(own.piece->written.segment, own.piece->written.deleted,
            {&behind, 1});
  }
  if (own.rows) {
    add_own(*own.rows, nullptr, {&behind, 1});
  }
  if (scope == Scope::Cold) {
    view->SealView();
  } else {
    view->Seal(&state);
  }
  return view;
}

StoreStats Store::VersionStats() const {
  const auto state = State();
  const auto cold = Build(*state, {}, Scope::Cold);
  auto stats = StoreStats::FromVersion(*cold);
  stats.numBufferedDocs = state->LiveDocs() - cold->LiveDocs();
  for (const auto& entry : state->entries) {
    if (!entry->Piece()) {
      stats.numFiles += std::popcount(entry->segment->Files().kinds);
    }
  }
  return stats;
}

uint64_t Store::LiveDocs() const {
  uint64_t live = 0;
  for (const auto& entry : State()->entries) {
    live += entry->Docs() - (entry->deleted ? entry->deleted->Count() : 0);
  }
  return live;
}

uint64_t Store::ByteSize() const {
  uint64_t bytes = 0;
  for (const auto& entry : State()->entries) {
    bytes += entry->segment->Bytes();
  }
  return bytes;
}

irs::TrackedVector<irs::SegmentView> Store::PieceView(
  std::span<const std::shared_ptr<const StoreEntry>> pieces,
  bool keep_deleted) {
  irs::TrackedVector<irs::SegmentView> views;
  views.reserve(pieces.size());
  for (const auto& piece : pieces) {
    views.emplace_back(*piece->segment,
                       keep_deleted ? nullptr : piece->deleted.get(),
                       piece->patches.get(), piece->first);
  }
  return views;
}

Store::Memory Store::InMemory() const {
  const auto state = State();
  Memory memory{.end = state->memory_end};
  for (const auto& entry : state->entries) {
    if (entry->piece) {
      memory.pieces.push_back(entry);
    }
  }
  return memory;
}

irs::TrackedVector<std::shared_ptr<const StoreEntry>> Store::MergeRun() const {
  auto pieces = InMemory().pieces;
  const auto docs_max = PieceDocsMax();
  PieceRuns runs{docs_max};
  for (size_t i = 0; i < pieces.size(); ++i) {
    if (!runs.Next(*pieces[i])) {
      continue;
    }
    const auto tier = PieceTier(pieces[i]->Docs());
    size_t begin = 0;
    if (tier > PieceTier(pieces[i - 1]->Docs())) {
      begin = i - 1;
      while (begin != 0 && Adjacent(*pieces[begin - 1], *pieces[begin]) &&
             PieceTier(pieces[begin - 1]->Docs()) < tier) {
        --begin;
      }
    } else {
      begin = i + 1 - kPieceFanIn;
    }
    uint64_t docs = 0;
    for (size_t j = begin; j <= i; ++j) {
      docs += pieces[j]->Docs();
    }
    SDB_ASSERT(docs <= docs_max);
    auto end = i + 1;
    for (; end != pieces.size() && Adjacent(*pieces[end - 1], *pieces[end]) &&
           Mergeable(*pieces[end], docs_max) &&
           PieceTier(pieces[end]->Docs()) <= tier &&
           docs + pieces[end]->Docs() <= docs_max;
         ++end) {
      docs += pieces[end]->Docs();
    }
    pieces.erase(pieces.begin() + end, pieces.end());
    pieces.erase(pieces.begin(), pieces.begin() + begin);
    return pieces;
  }
  return {};
}

std::shared_ptr<const irs::DocRemoval> Store::Resolve(
  const std::shared_ptr<const irs::DocRemoval>& removal) const {
  const auto state = State();
  const bool current = absl::c_all_of(removal->groups, [&](const auto& group) {
    return !FindMoved(*state, group.segment);
  });
  if (current) {
    return removal;
  }
  Mapped mapped;
  for (const auto& group : removal->groups) {
    Follow(*state, group.segment, group.docs, mapped);
  }
  return FinishRemoval(std::move(mapped));
}

Tick Store::Conflict(const irs::DocRemoval& removal, Tick snapshot) const {
  const auto state = State();
  if (state->tick <= snapshot) {
    return 0;
  }
  EntryIds ids;
  ids.reserve(removal.groups.size());
  for (const auto& group : removal.groups) {
    ids.push_back(group.segment);
  }
  const EntryPositions positions{state->entries, std::move(ids)};
  return absl::c_any_of(removal.groups,
                        [&](const auto& group) {
                          return Conflicting(
                            *state, positions.Find(group.segment),
                            group.segment, group.docs, snapshot);
                        })
           ? state->tick
           : 0;
}

StoreDelta Store::CommitDelta(const StoreCommit& commit,
                              LoggedRows&& rows) const {
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  StoreDelta delta;
  if (commit.replaces_rows) {
    delta.drop_memory = state.memory_end;
    for (const auto& entry : state.entries) {
      if (!entry->piece) {
        delta.drop.push_back(entry->Id());
      }
    }
  }
  const auto removed = commit.Removed();
  irs::TrackedFlatHashMap<uint64_t, const irs::DocumentMask*> deletes;
  if (!commit.segments.empty()) {
    deletes.reserve(removed.size());
    for (const auto& group : removed) {
      deletes.emplace(group.segment, &group.docs);
    }
  }
  const auto places = PlaceCommit(state, commit);
  if (places.insertion_order && !state.insertion_order) {
    delta.insertion_order = state.memory_end;
  }
  if (places.first != state.first_place) {
    delta.first_place = places.first;
  }
  delta.any_order = state.insertion_order && !places.insertion_order;
  irs::TrackedFlatHashSet<uint64_t> own;
  own.reserve(commit.segments.size());
  irs::TrackedFlatHashSet<uint64_t> dead;
  for (const auto& [written, _, runs] : commit.segments) {
    const auto& segment = written.segment;
    const auto id = segment->Id();
    own.insert(id);
    if (const auto it = deletes.find(id);
        it != deletes.end() &&
        DeletesAll(written.deleted.get(), *it->second, segment->Docs())) {
      dead.insert(id);
      continue;
    }
    delta.add.push_back(segment->Entry());
    if (places.insertion_order) {
      delta.runs.push_back(RunsFrom(places.segments, runs));
    }
  }
  const auto* sealed = commit.piece.written.segment.get();
  if (sealed) {
    SDB_ASSERT(rows.chunks != 0);
    rows.first = places.piece;
    delta.rows.push_back(std::move(rows));
  }
  EntryIds ids;
  ids.reserve(removed.size() + commit.patches.size());
  for (const auto& [id, docs] : removed) {
    if (!own.contains(id)) {
      ids.push_back(id);
    }
  }
  for (const auto& patch : commit.patches) {
    if (!own.contains(patch.segment)) {
      ids.push_back(patch.segment);
    }
  }
  const EntryPositions positions{state.entries, std::move(ids)};
  irs::TrackedFlatHashMap<uint64_t, size_t> segment_at;
  irs::TrackedFlatHashMap<uint64_t, size_t> piece_at;
  const auto changed = [](auto& at, irs::TrackedVector<SegmentDelta>& deltas,
                          uint64_t id) -> SegmentDelta& {
    const auto [it, added] = at.try_emplace(id, deltas.size());
    if (added) {
      deltas.push_back({.segment = id});
    }
    return deltas[it->second];
  };
  const auto segment = [&](uint64_t id) -> SegmentDelta& {
    return changed(segment_at, delta.segments, id);
  };
  const auto piece = [&](uint64_t first) -> SegmentDelta& {
    return changed(piece_at, delta.pieces, first);
  };
  const auto target_of = [&](uint64_t id,
                             const irs::DocumentMask* docs) -> SegmentDelta* {
    if (dead.contains(id)) {
      return nullptr;
    }
    if (sealed && id == sealed->Id()) {
      return &piece(places.piece);
    }
    if (own.contains(id)) {
      return &segment(id);
    }
    const auto* entry = positions.Find(id);
    if (!entry) {
      return nullptr;
    }
    if (entry->piece) {
      return &piece(entry->first);
    }
    if (docs && DeletesAll(entry->deleted.get(), *docs, entry->Docs())) {
      delta.drop.push_back(id);
      dead.insert(id);
      return nullptr;
    }
    return &segment(id);
  };
  for (const auto& [id, docs] : removed) {
    if (auto* target = target_of(id, &docs)) {
      target->deleted = {commit.removal, &docs};
    }
  }
  for (const auto& patch : commit.patches) {
    auto* target = target_of(patch.segment, nullptr);
    if (!target) {
      continue;
    }
    target->patched =
      target->patches.empty() && patch.same_rows && patch.rows.size() == 1
        ? patch.rows.front()
        : nullptr;
    if (!patch.staged.empty()) {
      SDB_ASSERT(patch.staged.size() == patch.fields.size());
      target->staged.resize(target->patches.size());
      target->staged.append_range(patch.staged);
    }
    target->patches.append_range(patch.fields);
  }
  delta.manifest = commit.manifest;
  return delta;
}

bool Store::Apply(duckdb::ClientContext& context, Tick tick,
                  StoreCommit&& commit) {
  absl::MutexLock lock{&_state_mutex};
  auto next = std::make_shared<StoreVersion>(*Head().state);
  auto& entries = next->entries;
  if (commit.manifest || commit.piece.written.segment ||
      !commit.segments.empty() || commit.removal || !commit.patches.empty() ||
      commit.replaces_rows) {
    next->written = tick;
    _last_write.store(tick, std::memory_order_release);
  }
  if (commit.manifest) {
    next->manifest = std::move(commit.manifest);
  }
  const bool replaced =
    commit.replaces_rows &&
    Leave(*next, tick, [](const StoreEntry&) { return true; });
  const auto committed = entries.size();
  const auto places = PlaceCommit(*next, commit);
  if (places.insertion_order && !next->insertion_order) {
    KeepInsertionOrder(*next);
    SDB_ASSERT(next->memory_end == places.segments);
  }
  next->insertion_order = places.insertion_order;
  next->first_place = places.first;
  if (commit.piece.written.segment) {
    auto entry =
      PieceEntry(std::move(commit.piece), places.piece, *LockedLayout(), {});
    if (places.insertion_order) {
      entry->runs = OneRun(places.piece);
    }
    entries.push_back(std::move(entry));
  }
  irs::containers::ReserveMore(entries, commit.segments.size());
  for (auto& segment : commit.segments) {
    auto runs = places.insertion_order ? RunsFrom(places.segments, segment.runs)
                                       : nullptr;
    auto entry = SegmentEntry(std::move(segment));
    entry->runs = std::move(runs);
    entries.push_back(std::move(entry));
  }
  next->memory_end = places.end;
  struct EntryChange {
    size_t index = 0;
    const irs::DocumentMask* deletes = nullptr;
    const SegmentPatch* patch = nullptr;
    std::shared_ptr<StoreEntry> rewritten;
  };
  irs::TrackedVector<EntryChange> changes;
  irs::TrackedVector<size_t> change_of(entries.size(), changes.max_size());
  const auto change = [&](size_t i) -> EntryChange& {
    if (change_of[i] == changes.max_size()) {
      change_of[i] = changes.size();
      changes.push_back({.index = i});
    }
    return changes[change_of[i]];
  };
  EntryIds ids;
  const auto removed = commit.Removed();
  ids.reserve(commit.patches.size() + removed.size());
  for (const auto& group : removed) {
    ids.push_back(group.segment);
  }
  for (const auto& patch : commit.patches) {
    ids.push_back(patch.segment);
  }
  const EntryPositions positions{entries, std::move(ids)};
  for (const auto& group : removed) {
    if (const auto i = positions[group.segment]; i != entries.size()) {
      auto& entry = change(i);
      SDB_ASSERT(!entry.deletes);
      entry.deletes = &group.docs;
    }
  }
  bool tracked = false;
  for (const auto& patch : commit.patches) {
    if (const auto i = positions[patch.segment]; i != entries.size()) {
      auto& entry = change(i);
      SDB_ASSERT(!entry.patch);
      entry.patch = &patch;
      tracked = tracked || i < committed;
    }
  }
  const auto oldest = catalog::Transactions::Get().Oldest();
  const auto parallel = irs::On(context);
  parallel(changes.size(), [&](size_t c) {
    auto& change = changes[c];
    auto entry = std::make_shared<StoreEntry>(*entries[change.index]);
    if (change.deletes) {
      AddDeletes(*entry, *change.deletes, parallel);
    }
    entry->patched.ForgetSettled(oldest);
    if (change.patch) {
      ApplyPatches(*entry, change.patch->fields, parallel);
      if (change.index < committed) {
        entry->patched.Add(tick, RowsOf(*change.patch));
      }
    }
    change.rewritten = std::move(entry);
  });
  for (auto& change : changes) {
    entries[change.index] = std::move(change.rewritten);
  }
  const bool emptied = Leave(*next, tick, Dead);
  Publish(std::move(next), tick, tick);
  return replaced || emptied || tracked;
}

std::shared_ptr<StoreEntry> Store::PieceEntry(
  HeldSegment piece, uint64_t first, const Layout& layout,
  std::span<const std::shared_ptr<const StoreEntry>> merged) const {
  auto entry = SegmentEntry(std::move(piece));
  entry->first = first;
  entry->piece = true;
  if (!layout.Sort()) {
    return entry;
  }
  if (merged.empty()) {
    entry->sort_footprint =
      irs::InputSortFootprint(entry->View(), *layout.Sort());
  }
  for (const auto& input : merged) {
    irs::AddSortFootprint(entry->sort_footprint, input->sort_footprint);
  }
  return entry;
}

std::shared_ptr<StoreEntry> Store::SegmentEntry(HeldSegment&& segment) const {
  auto entry = std::make_shared<StoreEntry>();
  entry->segment = std::move(segment.written.segment);
  entry->deleted = std::move(segment.written.deleted);
  entry->deleted_bytes = entry->deleted ? entry->deleted->ByteSize() : 0;
  entry->holds = std::move(segment.holds);
  return entry;
}

Store::Replacement Store::PrepareReplace(
  std::span<const uint64_t> replaced,
  std::span<const std::span<const irs::FieldPatch>> folded,
  irs::TrackedVector<std::shared_ptr<StoreEntry>>&& added,
  irs::TrackedVector<irs::DocMap>&& maps, uint64_t memory_below) const {
  SDB_ASSERT(folded.size() == replaced.size());
  SDB_ASSERT(absl::c_is_sorted(maps, irs::kBySourceRank));
  SDB_ASSERT(absl::c_none_of(maps, [](const irs::DocMap& map) {
    return map.rank_begin == map.rank_end;
  }));
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  Replacement replacement{.added = std::move(added), .maps = std::move(maps)};
  auto& delta = replacement.delta;
  delta.drop_memory = memory_below;
  EntryIds ids{replaced.begin(), replaced.end()};
  irs::TrackedVector<std::span<const irs::DocMap>> by_source;
  irs::ForEachSourceMaps(replacement.maps,
                         [&](std::span<const irs::DocMap> source_maps) {
                           ids.push_back(source_maps.front().source);
                           by_source.push_back(source_maps);
                         });
  const auto maps_of = [&](uint64_t source) {
    const auto it = absl::c_lower_bound(
      by_source, source, [](std::span<const irs::DocMap> maps, uint64_t id) {
        return maps.front().source < id;
      });
    return it != by_source.end() && it->front().source == source
             ? *it
             : std::span<const irs::DocMap>{};
  };
  const EntryPositions positions{state.entries, std::move(ids)};
  Mapped carried;
  irs::TrackedVector<CarriedRun> carried_runs;
  const auto to_carried =
    [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
    return carried[map.target];
  };
  for (const auto source_maps : by_source) {
    const auto* source = positions.Find(source_maps.front().source);
    if (!source) {
      for (const auto& map : source_maps) {
        irs::AddTargets(map, carried[map.target]);
      }
      continue;
    }
    if (source->deleted) {
      irs::MapDocs(source_maps, *source->deleted, to_carried);
    }
    if (state.insertion_order) {
      CarryRuns(*source, source_maps, carried_runs);
    }
  }
  auto runs = JoinRuns(state, replaced, std::move(carried_runs));
  irs::TrackedFlatHashMap<uint64_t, irs::TrackedVector<irs::FieldPatch>>
    carried_patches;
  using RowsByTick = absl::btree_map<
    Tick, irs::DocumentMaskBuilder, std::less<Tick>,
    irs::TrackedAllocator<std::pair<const Tick, irs::DocumentMaskBuilder>>>;
  irs::TrackedFlatHashMap<uint64_t, RowsByTick> carried_rows;
  const auto oldest = catalog::Transactions::Get().RefreshOldest();
  for (size_t r = 0; r < replaced.size(); ++r) {
    const auto* source = positions.Find(replaced[r]);
    if (!source) {
      continue;
    }
    replacement.replaced.push_back(replaced[r]);
    if (!source->piece) {
      delta.drop.push_back(replaced[r]);
    }
    const auto source_maps = maps_of(replaced[r]);
    for (const auto& [field, patch] : source->patches
                                        ? source->patches->Fields()
                                        : std::span<const irs::FieldPatch>{}) {
      const auto* since = FoldedPatch(folded[r], field);
      if (since == patch.get()) {
        continue;
      }
      CarryPatch(
        {.field = field, .patch = since ? patch->ChangesSince(*since) : patch},
        source_maps,
        [&](uint64_t target) -> auto& { return carried_patches[target]; });
    }
    source->patched.VisitAfter(oldest, [&](const PatchedRows& entry) {
      irs::MapDocs(source_maps, *entry.Rows(),
                   [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                     return carried_rows[map.target][entry.tick];
                   });
      return true;
    });
  }
  for (auto& entry : replacement.added) {
    if (state.insertion_order) {
      auto& kept = runs[entry->Id()];
      if (kept.empty() || kept.front().row != 0) {
        kept.insert(kept.begin(), RowRun{});
      }
      entry->runs = std::make_shared<const RowRuns>(std::move(kept));
    }
    if (const auto it = carried.find(entry->Id());
        it != carried.end() && !it->second.Empty()) {
      irs::DocumentMaskBuilder mask;
      if (entry->deleted) {
        mask.Merge(*entry->deleted);
      }
      mask.Merge(it->second);
      SetDeletes(*entry, std::move(mask).Finish());
    }
    if (auto it = carried_patches.find(entry->Id());
        it != carried_patches.end() && !it->second.empty()) {
      SDB_ASSERT(!entry->patches);
      entry->patches =
        std::make_shared<const irs::SegmentPatches>(std::move(it->second));
    }
    if (auto it = carried_rows.find(entry->Id()); it != carried_rows.end()) {
      for (auto& [tick, rows] : it->second) {
        if (!rows.Empty()) {
          entry->patched.Add(
            tick,
            std::make_shared<const irs::DocumentMask>(
              std::move(rows).Finish(irs::DocumentMaskBuilder::kCanonical)));
        }
      }
    }
    if (entry->piece || Dead(*entry)) {
      continue;
    }
    delta.add.push_back(entry->segment->Entry());
    if (state.insertion_order) {
      delta.runs.push_back(entry->runs);
    }
    SegmentDelta changes{.segment = entry->Id()};
    if (entry->deleted && !entry->deleted->Empty()) {
      changes.deleted = entry->deleted;
    }
    if (entry->patches) {
      changes.patches.assign(entry->patches->Fields().begin(),
                             entry->patches->Fields().end());
    }
    if (changes.deleted || !changes.patches.empty()) {
      delta.segments.push_back(std::move(changes));
    }
  }
  return replacement;
}

std::shared_ptr<const StoreVersion> Store::Replace(Tick tick,
                                                   Replacement&& replacement) {
  absl::MutexLock lock{&_state_mutex};
  auto next = std::make_shared<StoreVersion>(*Head().state);
  auto& entries = next->entries;
  auto moved = next->moved ? std::make_shared<MovedSegments>(*next->moved)
                           : std::make_shared<MovedSegments>();
  const EntryPositions positions{
    entries, {replacement.replaced.begin(), replacement.replaced.end()}};
  irs::TrackedFlatHashMap<uint64_t, MovedSegment> sources;
  auto at = entries.size();
  for (const auto id : replacement.replaced) {
    if (const auto i = positions[id]; i != entries.size()) {
      sources.try_emplace(id, MovedSegment{.tick = tick});
      at = std::min(at, i);
    }
  }
  irs::ForEachSourceMaps(
    replacement.maps, [&](std::span<irs::DocMap> source_maps) {
      if (const auto it = sources.find(source_maps.front().source);
          it != sources.end()) {
        it->second.maps.assign(std::make_move_iterator(source_maps.begin()),
                               std::make_move_iterator(source_maps.end()));
      }
    });
  for (auto& [id, source] : sources) {
    moved->insert_or_assign(
      id, std::make_shared<const MovedSegment>(std::move(source)));
  }
  std::erase_if(
    entries, [&](const auto& entry) { return sources.contains(entry->Id()); });
  next->moved = std::move(moved);
  for (auto& entry : replacement.added) {
    if (entry->piece) {
      entries.insert(entries.begin() + at++, std::move(entry));
    } else {
      entries.push_back(std::move(entry));
    }
  }
  Leave(*next, tick, Dead);
  Publish(next, tick, tick);
  return next;
}

void Store::Reopen(Tick tick, std::span<const uint64_t> entries) {
  absl::MutexLock lock{&_state_mutex};
  auto next = SameEntries();
  const EntryPositions positions{next->entries,
                                 {entries.begin(), entries.end()}};
  bool reopened = false;
  for (const auto id : entries) {
    const auto i = positions[id];
    if (i == next->entries.size()) {
      continue;
    }
    next->entries[i] = ReopenEntry(*next->entries[i]);
    reopened = true;
  }
  if (!reopened) {
    return;
  }
  next->tick = tick;
  next->layout = LockedLayout();
  CountPieces(*next);
  next->Seal(nullptr);
  _versions->Publish(std::move(next), tick);
}

bool Store::Collectable(Tick oldest) const {
  const auto state = State();
  return (state->moved && absl::c_any_of(*state->moved,
                                         [&](const auto& entry) {
                                           return entry.second->tick <= oldest;
                                         })) ||
         absl::c_any_of(state->entries, [&](const auto& entry) {
           return entry->patched.Settled(oldest);
         });
}

void Store::Collect(Tick tick, Tick oldest) {
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  const auto settled = [&](const auto& entry) {
    return entry.second->tick <= oldest;
  };
  const bool moved = state.moved && absl::c_any_of(*state.moved, settled);
  const bool patched = absl::c_any_of(state.entries, [&](const auto& entry) {
    return entry->patched.Settled(oldest);
  });
  if (!moved && !patched) {
    return;
  }
  auto next = SameEntries();
  if (moved) {
    auto kept = std::make_shared<MovedSegments>(*state.moved);
    absl::erase_if(*kept, settled);
    if (kept->empty()) {
      next->moved.reset();
    } else {
      next->moved = std::move(kept);
    }
  }
  for (auto& entry : next->entries) {
    if (entry->patched.Settled(oldest)) {
      auto pruned = std::make_shared<StoreEntry>(*entry);
      pruned->patched.ForgetSettled(oldest);
      entry = std::move(pruned);
    }
  }
  Publish(std::move(next), tick, state.arranged);
}

void Store::PublishLayout(Tick tick) {
  absl::MutexLock lock{&_state_mutex};
  if (Head().state->layout != LockedLayout()) {
    Publish(SameEntries(), tick, tick);
  }
}

bool Store::Unsettled() const {
  return absl::c_any_of(State()->entries,
                        [](const auto& entry) { return entry->piece; });
}

std::shared_ptr<const StoreVersion> Store::HeadState() const {
  absl::MutexLock lock{&_state_mutex};
  return Head().state;
}

void Store::Recover(StoreReplay&& replay) {
  const auto layout = CurrentLayout();
  absl::MutexLock lock{&_state_mutex};
  auto next = std::make_shared<StoreVersion>(*Head().state);
  next->memory_end = replay.MemoryEnd();
  next->first_place = replay.FirstPlace();
  next->insertion_order = replay.InsertionOrder();
  next->manifest = replay.Manifest();
  auto entries = std::move(replay).Entries(*this, *layout);
  next->entries.assign(std::make_move_iterator(entries.begin()),
                       std::make_move_iterator(entries.end()));
  CountPieces(*next);
  next->Seal(Head().state.get());
  _versions->ReplaceInitial(std::move(next));
}

}  // namespace sdb::search
