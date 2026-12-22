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
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/column/hot_column_reader.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge/merge_order.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <utility>

#include "catalog/transaction.h"
#include "search/store.h"
#include "search/version_chain.tpp"

namespace sdb::search {
namespace {

using Entries = std::vector<std::shared_ptr<const StoreEntry>>;

size_t PieceTier(uint32_t docs) noexcept {
  SDB_ASSERT(docs != 0);
  return (std::bit_width(docs) - 1) / kPieceTierBits;
}

bool Adjacent(const StoreEntry& lhs, const StoreEntry& rhs) noexcept {
  return lhs.first + lhs.Docs() == rhs.first;
}

bool Mergeable(const StoreEntry& piece) noexcept {
  return piece.Docs() < irs::doc_limits::kMaxDocs / (2 * kPieceFanIn);
}

class PieceRuns {
 public:
  bool Next(const StoreEntry& piece) noexcept {
    const auto* previous = std::exchange(_previous, &piece);
    if (!previous || !Adjacent(*previous, piece) || !Mergeable(*previous) ||
        !Mergeable(piece)) {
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
};

const StoreEntry* FindEntry(const StoreVersion& state, uint64_t id) noexcept {
  const auto it = absl::c_find_if(
    state.entries, [&](const auto& entry) { return entry->Id() == id; });
  return it == state.entries.end() ? nullptr : it->get();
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
  const auto it = state.moved->find(id);
  return it == state.moved->end() ? nullptr : it->second.get();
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

bool LeaveDead(StoreVersion& state, Tick tick) {
  std::shared_ptr<MovedSegments> moved;
  std::shared_ptr<const MovedSegment> deleted;
  std::erase_if(state.entries, [&](const auto& entry) {
    if (!Dead(*entry)) {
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
  duckdb::DatabaseInstance& db, uint64_t id,
  const duckdb::ColumnDataCollection& rows,
  std::span<const irs::field_id> columns) {
  const auto& types = rows.Types();
  std::vector<irs::StagedColumn> staged;
  staged.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    staged.push_back(irs::StagedColumn{.id = columns[i], .type = types[i]});
  }
  for (duckdb::idx_t c = 0; c < rows.ChunkCount(); ++c) {
    duckdb::DataChunk chunk;
    rows.InitializeScanChunk(duckdb::Allocator::DefaultAllocator(), chunk);
    rows.FetchChunk(c, chunk);
    for (size_t i = 0; i < staged.size(); ++i) {
      staged[i].chunks.push_back(
        irs::WriteChunk{duckdb::Vector::Ref(chunk.data[i]), chunk.size()});
    }
  }
  std::vector<std::unique_ptr<irs::ColumnReader>> readers;
  readers.reserve(staged.size());
  for (auto& column : staged) {
    readers.push_back(
      irs::HotColumnReader::Make(db, std::move(column), nullptr));
  }
  return std::make_shared<const irs::Segment>(
    id, static_cast<uint32_t>(rows.Count()), 0,
    std::make_shared<const irs::SegmentReader>(db, std::move(readers)));
}

using Mapped = irs::containers::FlatHashMap<uint64_t, irs::DocumentMaskBuilder>;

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

bool PatchedAfter(const StoreEntry& entry, const irs::DocumentMask& docs,
                  Tick snapshot) {
  const auto first = docs.Min();
  const auto last = docs.Max();
  return absl::c_any_of(entry.patched, [&](const PatchedRows& rows) {
    return rows.tick > snapshot && rows.Intersects(docs, first, last);
  });
}

bool Settled(const StoreEntry& entry, Tick oldest) noexcept {
  return absl::c_any_of(entry.patched, [&](const PatchedRows& rows) {
    return rows.tick <= oldest;
  });
}

void ForgetSettled(StoreEntry& entry, Tick oldest) {
  std::erase_if(entry.patched,
                [&](const PatchedRows& rows) { return rows.tick <= oldest; });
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

void MergeField(std::vector<irs::FieldPatch>& fields, irs::field_id field,
                const duckdb::LogicalType& type, std::span<const uint64_t> rows,
                const duckdb::Vector& values) {
  const auto it = absl::c_lower_bound(
    fields, field, [](const irs::FieldPatch& entry, irs::field_id id) {
      return entry.field < id;
    });
  if (it != fields.end() && it->field == field) {
    it->patch = irs::ColumnPatch::Merge(it->patch.get(), type, rows, values);
  } else {
    fields.insert(
      it, {
            .field = field,
            .patch = irs::ColumnPatch::Merge(nullptr, type, rows, values),
          });
  }
}

template<typename Emit>
void MapEntries(std::span<const irs::DocMap> maps,
                std::span<const uint64_t> rows, const duckdb::Vector& values,
                Emit&& emit) {
  irs::MapRows(
    maps, rows,
    [&](const irs::DocMap& map, std::span<const irs::MappedRow> mapped) {
      std::vector<uint64_t> target_rows;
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
                 std::vector<SegmentPatch>& out) {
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

std::vector<SegmentPatch> FollowPatches(const StoreVersion& state,
                                        std::vector<SegmentPatch> patches) {
  std::vector<SegmentPatch> result;
  std::vector<SegmentPatch> next;
  for (auto& patch : patches) {
    next.clear();
    if (Current(state, patch)) {
      next.push_back(std::move(patch));
    } else {
      for (const auto& [field, column] : patch.fields) {
        const auto entries = column->EntriesSince(nullptr);
        FollowPatch(state, patch.segment, field, column->Type(), entries.rows,
                    entries.values, next);
      }
    }
    MergeSegmentPatches(result, std::move(next));
  }
  return result;
}

using CarriedPatches =
  absl::FunctionRef<std::vector<irs::FieldPatch>&(uint64_t target)>;

void CarryEntries(irs::field_id field, const duckdb::LogicalType& type,
                  const irs::ColumnPatch::Entries& entries,
                  std::span<const irs::DocMap> maps, CarriedPatches out) {
  MapEntries(maps, entries.rows, entries.values,
             [&](const irs::DocMap& map, std::span<const uint64_t> target_rows,
                 const duckdb::Vector& picked) {
               MergeField(out(map.target), field, type, target_rows, picked);
             });
}

void ApplyPatches(StoreEntry& entry, std::span<const irs::FieldPatch> added,
                  irs::Parallel parallel) {
  std::vector<irs::FieldPatch> fields;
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
  const auto it = absl::c_lower_bound(
    folded, field, [](const irs::FieldPatch& entry, irs::field_id id) {
      return entry.field < id;
    });
  return it != folded.end() && it->field == field ? it->patch.get() : nullptr;
}

std::shared_ptr<const StoreVersion> InitialState(
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  auto initial = std::make_shared<StoreVersion>();
  initial->config = std::move(config);
  return initial;
}

struct RowPlaces {
  uint64_t segments = 0;
  uint64_t piece = 0;
  bool insertion_order = false;
};

RowPlaces PlaceRows(const StoreVersion& state, const StoreCommit& commit) {
  RowPlaces places{
    .segments = state.memory_end,
    .piece = state.memory_end,
    .insertion_order = state.insertion_order ||
                       (commit.insertion_order &&
                        (commit.piece.segment || !commit.segments.empty())),
  };
  if (!places.insertion_order) {
    return places;
  }
  if (!state.insertion_order) {
    for (const auto& entry : state.entries) {
      places.segments += entry->piece ? 0 : entry->Docs();
    }
  }
  places.piece = places.segments;
  for (const auto& written : commit.segments) {
    places.piece += written.segment->Docs();
  }
  return places;
}

void KeepInsertionOrder(StoreVersion& state) {
  const auto pieces_end = absl::c_stable_partition(
    state.entries, [](const auto& entry) { return entry->piece; });
  std::span segments{pieces_end, state.entries.end()};
  absl::c_sort(segments, [](const auto& lhs, const auto& rhs) {
    return lhs->Id() < rhs->Id();
  });
  for (auto& entry : segments) {
    auto placed = std::make_shared<StoreEntry>(*entry);
    placed->first = state.memory_end;
    state.memory_end += placed->Docs();
    entry = std::move(placed);
  }
  state.insertion_order = true;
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

}  // namespace

void MergePatches(std::vector<irs::FieldPatch>& patches,
                  std::span<const irs::FieldPatch> added,
                  irs::Parallel parallel) {
  for (const auto& [field, patch] : added) {
    const auto it = absl::c_lower_bound(
      patches, field, [](const irs::FieldPatch& entry, irs::field_id id) {
        return entry.field < id;
      });
    if (it != patches.end() && it->field == field) {
      it->patch = irs::ColumnPatch::Merge(it->patch.get(), *patch, parallel);
    } else {
      patches.insert(
        it, {
              .field = field,
              .patch = irs::ColumnPatch::Merge(nullptr, *patch, parallel),
            });
    }
  }
}

void SlicePatches(std::span<const irs::FieldPatch> patches, uint64_t first,
                  uint64_t end, std::vector<irs::FieldPatch>& out) {
  for (const auto& [field, patch] : patches) {
    if (!patch->Overlaps(first, end)) {
      continue;
    }
    const auto entries = patch->EntriesSince(nullptr);
    const auto& rows = entries.rows;
    const auto begin = absl::c_lower_bound(rows, first) - rows.begin();
    const auto stop = absl::c_lower_bound(rows, end) - rows.begin();
    if (begin == stop) {
      continue;
    }
    std::vector<uint64_t> sliced_rows;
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
         !delta.manifest && !delta.insertion_order;
}

void AddSegmentPatch(std::vector<SegmentPatch>& patches, uint64_t segment,
                     irs::field_id field, const duckdb::LogicalType& type,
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

std::vector<SegmentPatch> SegmentPatchBuilder::Finish() && {
  std::vector<SegmentPatch> patches;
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

std::vector<SegmentPatch> ResolvePatches(const StoreVersion& state,
                                         std::vector<SegmentPatch>&& patches) {
  if (PatchesCurrent(state, patches)) {
    return std::move(patches);
  }
  return FollowPatches(state, std::move(patches));
}

void MergeSegmentPatches(std::vector<SegmentPatch>& into,
                         std::vector<SegmentPatch>&& added) {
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
      absl::c_move(patch.rows, std::back_inserter(it->rows));
    } else {
      it->rows.clear();
    }
    it->staged.clear();
    MergePatches(it->fields, patch.fields);
  }
}

void CarrySegmentPatches(std::vector<SegmentPatch>& patches, uint64_t source,
                         std::span<const irs::DocMap> maps) {
  const auto it = absl::c_find_if(patches, [&](const SegmentPatch& entry) {
    return entry.segment == source;
  });
  if (it == patches.end()) {
    return;
  }
  const auto fields = std::move(it->fields);
  patches.erase(it);
  std::vector<irs::ColumnPatch::Entries> entries;
  entries.reserve(fields.size());
  for (const auto& [field, patch] : fields) {
    entries.push_back(patch->EntriesSince(nullptr));
  }
  const auto source_maps = irs::MapsOf(maps, source);
  absl::btree_map<uint64_t, std::vector<irs::FieldPatch>> by_target;
  for (size_t f = 0; f != fields.size(); ++f) {
    CarryEntries(fields[f].field, fields[f].patch->Type(), entries[f],
                 source_maps,
                 [&](uint64_t target) -> auto& { return by_target[target]; });
  }
  std::vector<SegmentPatch> carried;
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

LiveSegments::LiveSegments(
  std::shared_ptr<const StoreVersion> state,
  std::span<const std::shared_ptr<const irs::DocRemoval>> removals)
  : _state{std::move(state)} {
  Mapped removed;
  for (const auto& removal : removals) {
    for (const auto& group : removal->groups) {
      Follow(*_state, group.segment, group.docs, removed);
    }
  }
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

void Store::OpenVersions(
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  {
    absl::MutexLock lock{&_state_mutex};
    _config = config;
  }
  _versions.emplace(InitialState(std::move(config)));
}

std::shared_ptr<const StoreVersion> Store::State() const {
  return _versions->Latest(catalog::Transactions::Get().SharedWalks());
}

void Store::Publish(std::shared_ptr<StoreVersion> state, Tick tick,
                    Tick layout) {
  state->tick = tick;
  state->layout = layout;
  state->config = _config;
  CountPieces(*state);
  state->Seal(Head().state.get());
  _versions->Publish(std::move(state), tick);
}

void Store::CountPieces(const StoreVersion& state) noexcept {
  uint64_t bytes = 0;
  uint64_t dirty = 0;
  irs::SortFootprint sort_footprint;
  PieceRuns runs;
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
  Mapped own_removed;
  for (const auto& removal : own.removals) {
    for (const auto& group : removal->groups) {
      Follow(state, group.segment, group.docs, own_removed);
    }
  }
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
  std::vector<SegmentPatch> followed;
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
    std::vector<irs::FieldPatch> fields;
    if (committed) {
      fields.assign(committed->Fields().begin(), committed->Fields().end());
    }
    MergePatches(fields, it->fields);
    return std::make_shared<const irs::SegmentPatches>(std::move(fields));
  };
  auto view = std::make_unique<StoreVersion>();
  view->moved = state.moved;
  view->config = state.config;
  view->manifest = state.manifest;
  view->tick = state.tick;
  view->layout = state.layout;
  view->memory_end = state.memory_end;
  view->insertion_order = state.insertion_order;
  view->entries.reserve(state.entries.size() + own.segments.size() + 1);
  for (const auto& entry : state.entries) {
    if (scope == Scope::Cold && entry->Piece()) {
      if (state.insertion_order) {
        view->gaps.push_back(view->entries.size());
      }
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
  const auto add_own =
    [&](std::shared_ptr<const irs::Segment> segment,
        const std::shared_ptr<const irs::DocumentMask>& deleted) {
      auto entry = std::make_shared<StoreEntry>();
      entry->deleted = with_own(segment->Id(), deleted);
      entry->patches = with_patches(segment->Id(), nullptr);
      entry->segment = std::move(segment);
      view->entries.push_back(std::move(entry));
    };
  for (const auto& segment : own.segments) {
    add_own(segment.segment, segment.deleted);
  }
  if (own.rows && own.rows->Count() != 0) {
    add_own(OwnRowsSegment(irs::Runtime::Get().Db(), own.rows_id, *own.rows,
                           own.row_columns),
            nullptr);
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

std::vector<irs::SegmentView> Store::PieceView(
  std::span<const std::shared_ptr<const StoreEntry>> pieces,
  bool keep_deleted) {
  std::vector<irs::SegmentView> views;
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
    } else if (state->insertion_order && memory.neighbours == 0) {
      memory.neighbours = memory.pieces.size();
    }
  }
  if (memory.neighbours == 0) {
    memory.neighbours = memory.pieces.size();
  }
  return memory;
}

std::vector<std::shared_ptr<const StoreEntry>> Store::MergeRun() const {
  auto pieces = InMemory().pieces;
  PieceRuns runs;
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
    for (; docs > irs::doc_limits::kMaxDocs; ++begin) {
      docs -= pieces[begin]->Docs();
    }
    if (begin == i) {
      continue;
    }
    auto end = i + 1;
    for (; end != pieces.size() && Adjacent(*pieces[end - 1], *pieces[end]) &&
           Mergeable(*pieces[end]) && PieceTier(pieces[end]->Docs()) <= tier &&
           docs + pieces[end]->Docs() <= irs::doc_limits::kMaxDocs;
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
  auto resolved = std::make_shared<irs::DocRemoval>();
  resolved->groups.reserve(mapped.size());
  for (auto& [id, docs] : mapped) {
    if (!docs.Empty()) {
      resolved->groups.push_back({
        .segment = id,
        .docs = std::move(docs).Finish(irs::DocumentMaskBuilder::kCanonical),
      });
    }
  }
  return resolved;
}

void ThrowConcurrentUpdate() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG("could not serialize access due to concurrent update"));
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

std::vector<SegmentPatch> Store::Resolve(
  std::vector<SegmentPatch>&& patches) const {
  return ResolvePatches(*State(), std::move(patches));
}

StoreDelta Store::CommitDelta(const StoreCommit& commit,
                              LoggedRows&& rows) const {
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  StoreDelta delta;
  irs::containers::FlatHashMap<uint64_t,
                               std::shared_ptr<const irs::DocumentMask>>
    deletes;
  Mapped removed;
  for (const auto& removal : commit.removals) {
    for (const auto& group : removal->groups) {
      const auto [it, first] = deletes.try_emplace(
        group.segment,
        std::shared_ptr<const irs::DocumentMask>{removal, &group.docs});
      if (!first) {
        auto& docs = removed[group.segment];
        if (docs.Empty()) {
          docs.Merge(*it->second);
        }
        docs.Merge(group.docs);
      }
    }
  }
  for (auto& [id, docs] : removed) {
    deletes[id] = std::make_shared<const irs::DocumentMask>(
      std::move(docs).Finish(irs::DocumentMaskBuilder::kCanonical));
  }
  const auto places = PlaceRows(state, commit);
  if (places.insertion_order && !state.insertion_order) {
    delta.insertion_order = state.memory_end;
  }
  irs::containers::FlatHashSet<uint64_t> own;
  irs::containers::FlatHashSet<uint64_t> dead;
  auto end = places.segments;
  for (const auto& written : commit.segments) {
    const auto& segment = written.segment;
    const auto id = segment->Id();
    const auto first = end;
    end += segment->Docs();
    own.insert(id);
    if (const auto it = deletes.find(id);
        it != deletes.end() &&
        DeletesAll(written.deleted.get(), *it->second, segment->Docs())) {
      dead.insert(id);
      continue;
    }
    delta.add.push_back(segment->Entry());
    if (places.insertion_order) {
      delta.positions.push_back(first);
    }
  }
  if (commit.piece.segment) {
    SDB_ASSERT(rows.chunks != 0);
    rows.first = places.piece;
    delta.rows.push_back(std::move(rows));
  }
  EntryIds ids;
  for (const auto& [id, docs] : deletes) {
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
  irs::containers::FlatHashMap<uint64_t, size_t> segment_at;
  irs::containers::FlatHashMap<uint64_t, size_t> piece_at;
  const auto changed = [](auto& at, std::vector<SegmentDelta>& deltas,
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
  for (auto& [id, docs] : deletes) {
    if (own.contains(id)) {
      if (!dead.contains(id)) {
        segment(id).deleted = std::move(docs);
      }
      continue;
    }
    const auto* entry = positions.Find(id);
    if (!entry) {
      continue;
    }
    if (entry->piece) {
      piece(entry->first).deleted = std::move(docs);
    } else if (DeletesAll(entry->deleted.get(), *docs, entry->Docs())) {
      delta.drop.push_back(id);
      dead.insert(id);
    } else {
      segment(id).deleted = std::move(docs);
    }
  }
  for (const auto& patch : commit.patches) {
    if (dead.contains(patch.segment)) {
      continue;
    }
    SegmentDelta* target = nullptr;
    if (commit.piece.segment && patch.segment == commit.piece.segment->Id()) {
      target = &piece(places.piece);
    } else if (own.contains(patch.segment)) {
      target = &segment(patch.segment);
    } else if (const auto* entry = positions.Find(patch.segment)) {
      target = entry->piece ? &piece(entry->first) : &segment(patch.segment);
    } else {
      continue;
    }
    target->patched =
      target->patches.empty() && patch.same_rows && patch.rows.size() == 1
        ? patch.rows.front()
        : nullptr;
    if (!patch.staged.empty()) {
      SDB_ASSERT(patch.staged.size() == patch.fields.size());
      target->staged.resize(target->patches.size());
      absl::c_copy(patch.staged, std::back_inserter(target->staged));
    }
    absl::c_copy(patch.fields, std::back_inserter(target->patches));
  }
  delta.manifest = commit.manifest;
  return delta;
}

bool Store::Apply(duckdb::ClientContext& context, Tick tick,
                  StoreCommit&& commit) {
  absl::MutexLock lock{&_state_mutex};
  auto next = std::make_shared<StoreVersion>(*Head().state);
  auto& entries = next->entries;
  if (commit.manifest) {
    next->manifest = std::move(commit.manifest);
  }
  if (commit.piece.segment || !commit.segments.empty() ||
      !commit.removals.empty() || !commit.patches.empty()) {
    _last_write.store(tick, std::memory_order_release);
  }
  const auto committed = entries.size();
  const auto places = PlaceRows(*next, commit);
  if (places.insertion_order && !next->insertion_order) {
    KeepInsertionOrder(*next);
  }
  SDB_ASSERT(next->memory_end == places.segments);
  irs::containers::ReserveMore(entries, commit.segments.size() + 1);
  const auto add_piece = [&] {
    if (commit.piece.segment) {
      auto entry = PieceEntry(std::move(commit.piece), next->memory_end, {});
      next->memory_end += entry->Docs();
      entries.push_back(std::move(entry));
    }
  };
  if (!places.insertion_order) {
    add_piece();
  }
  for (auto& segment : commit.segments) {
    auto entry = SegmentEntry(std::move(segment));
    if (places.insertion_order) {
      entry->first = next->memory_end;
      next->memory_end += entry->Docs();
    }
    entries.push_back(std::move(entry));
  }
  if (places.insertion_order) {
    add_piece();
  }
  struct EntryChange {
    size_t index = 0;
    std::vector<const irs::DocumentMask*> deletes;
    const SegmentPatch* patch = nullptr;
    std::shared_ptr<StoreEntry> rewritten;
  };
  std::vector<EntryChange> changes;
  std::vector<size_t> change_of(entries.size(), changes.max_size());
  const auto change = [&](size_t i) -> EntryChange& {
    if (change_of[i] == changes.max_size()) {
      change_of[i] = changes.size();
      changes.push_back({.index = i});
    }
    return changes[change_of[i]];
  };
  EntryIds ids;
  size_t id_count = commit.patches.size();
  for (const auto& removal : commit.removals) {
    id_count += removal->groups.size();
  }
  ids.reserve(id_count);
  for (const auto& removal : commit.removals) {
    for (const auto& group : removal->groups) {
      ids.push_back(group.segment);
    }
  }
  for (const auto& patch : commit.patches) {
    ids.push_back(patch.segment);
  }
  const EntryPositions positions{entries, std::move(ids)};
  for (const auto& removal : commit.removals) {
    for (const auto& group : removal->groups) {
      if (const auto i = positions[group.segment]; i != entries.size()) {
        change(i).deletes.push_back(&group.docs);
      }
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
    for (const auto* docs : change.deletes) {
      AddDeletes(*entry, *docs, parallel);
    }
    ForgetSettled(*entry, oldest);
    if (change.patch) {
      ApplyPatches(*entry, change.patch->fields, parallel);
      if (change.index < committed) {
        entry->patched.emplace_back(tick, RowsOf(*change.patch));
      }
    }
    change.rewritten = std::move(entry);
  });
  for (auto& change : changes) {
    entries[change.index] = std::move(change.rewritten);
  }
  const bool emptied = LeaveDead(*next, tick);
  Publish(std::move(next), tick, tick);
  return emptied || tracked;
}

std::shared_ptr<StoreEntry> Store::PieceEntry(
  irs::WrittenSegment piece, uint64_t first,
  std::span<const std::shared_ptr<const StoreEntry>> merged) const {
  auto entry = std::make_shared<StoreEntry>();
  entry->segment = std::move(piece.segment);
  entry->deleted = std::move(piece.deleted);
  entry->deleted_bytes = entry->deleted ? entry->deleted->ByteSize() : 0;
  entry->first = first;
  entry->piece = true;
  if (_sort.empty()) {
    return entry;
  }
  if (merged.empty()) {
    entry->sort_footprint = irs::InputSortFootprint(entry->View(), _sort);
  }
  for (const auto& input : merged) {
    irs::AddSortFootprint(entry->sort_footprint, input->sort_footprint);
  }
  return entry;
}

std::shared_ptr<StoreEntry> Store::SegmentEntry(
  irs::WrittenSegment&& segment) const {
  auto entry = std::make_shared<StoreEntry>();
  entry->segment = std::move(segment.segment);
  entry->deleted = std::move(segment.deleted);
  entry->deleted_bytes = entry->deleted ? entry->deleted->ByteSize() : 0;
  return entry;
}

Store::Replacement Store::PrepareReplace(
  std::span<const uint64_t> replaced,
  std::span<const std::span<const irs::FieldPatch>> folded,
  std::vector<std::shared_ptr<StoreEntry>>&& added,
  std::vector<irs::DocMap>&& maps, uint64_t memory_below) const {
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
  std::vector<std::span<const irs::DocMap>> by_source;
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
  irs::containers::FlatHashMap<uint64_t, uint64_t> first_rows;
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
      for (const auto& map : source_maps) {
        const auto row = source->first + map.rank_begin;
        auto& first = first_rows.try_emplace(map.target, row).first->second;
        first = std::min(first, row);
      }
    }
  }
  irs::containers::FlatHashMap<uint64_t, std::vector<irs::FieldPatch>>
    carried_patches;
  irs::containers::FlatHashMap<
    uint64_t, irs::containers::FlatHashMap<Tick, irs::DocumentMaskBuilder>>
    carried_rows;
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
      const auto entries = patch->EntriesSince(since);
      if (entries.rows.empty()) {
        continue;
      }
      CarryEntries(
        field, patch->Type(), entries, source_maps,
        [&](uint64_t target) -> auto& { return carried_patches[target]; });
    }
    for (const auto& entry : source->patched) {
      if (entry.tick <= oldest) {
        continue;
      }
      irs::MapDocs(source_maps, *entry.Rows(),
                   [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                     return carried_rows[map.target][entry.tick];
                   });
    }
  }
  for (auto& entry : replacement.added) {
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
          entry->patched.emplace_back(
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
      entry->first = first_rows.at(entry->Id());
      delta.positions.push_back(entry->first);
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
  irs::containers::FlatHashMap<uint64_t, MovedSegment> sources;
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
    const auto place = [&] {
      if (next->insertion_order) {
        return absl::c_upper_bound(entries, entry, kByFirstRow);
      }
      return entry->piece ? entries.begin() + at++ : entries.end();
    }();
    entries.insert(place, std::move(entry));
  }
  LeaveDead(*next, tick);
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
  next->config = _config;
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
           return Settled(*entry, oldest);
         });
}

void Store::Collect(Tick tick, Tick oldest) {
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  const auto settled = [&](const auto& entry) {
    return entry.second->tick <= oldest;
  };
  const bool moved = state.moved && absl::c_any_of(*state.moved, settled);
  const bool patched = absl::c_any_of(
    state.entries, [&](const auto& entry) { return Settled(*entry, oldest); });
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
    if (Settled(*entry, oldest)) {
      auto pruned = std::make_shared<StoreEntry>(*entry);
      ForgetSettled(*pruned, oldest);
      entry = std::move(pruned);
    }
  }
  Publish(std::move(next), tick, state.layout);
}

void Store::SetConfig(
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  absl::MutexLock lock{&_state_mutex};
  _config = std::move(config);
}

void Store::PublishConfig(Tick tick) {
  absl::MutexLock lock{&_state_mutex};
  if (Head().state->config != _config) {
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

void Store::Recover(std::vector<std::shared_ptr<StoreEntry>> entries,
                    uint64_t memory_end, bool insertion_order,
                    std::shared_ptr<const FileManifest> manifest) {
  absl::MutexLock lock{&_state_mutex};
  auto next = std::make_shared<StoreVersion>(*Head().state);
  next->entries.assign(std::make_move_iterator(entries.begin()),
                       std::make_move_iterator(entries.end()));
  next->memory_end = memory_end;
  next->insertion_order = insertion_order;
  next->manifest = std::move(manifest);
  next->config = _config;
  CountPieces(*next);
  next->Seal(Head().state.get());
  _versions->ReplaceInitial(std::move(next));
}

}  // namespace sdb::search
