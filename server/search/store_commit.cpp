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
#include <absl/container/inlined_vector.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <array>
#include <bit>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <iresearch/formats/column/hot_column_reader.hpp>
#include <iresearch/formats/column/segment_columns.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/utils/containers/fixed.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/tracked.hpp>
#include <span>
#include <tuple>
#include <utility>

#include "catalog/transaction.h"
#include "pg/connection_context.h"
#include "search/store.h"
#include "search/version_chain.tpp"

namespace sdb::search {
namespace {

using Entries = std::vector<std::shared_ptr<const StoreEntry>>;

size_t PieceTier(irs::doc_id_t docs) noexcept {
  SDB_ASSERT(docs != 0);
  return static_cast<size_t>(std::bit_width(docs) - 1) / kPieceTierBits;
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
  return std::make_shared<const irs::Segment>(
    id, static_cast<irs::doc_id_t>(rows.Count()), 0,
    std::make_unique<const irs::SegmentColumns>(
      db,
      [&](irs::MemoryArena& arena) {
        auto local = arena.Local();
        const irs::containers::Fixed<duckdb::DataChunk> chunks{
          local, rows.ChunkCount(), [&](duckdb::DataChunk& chunk, size_t c) {
            rows.InitializeScanChunk(irs::DuckDBEngine::TrackingAllocator(),
                                     chunk);
            rows.FetchChunk(c, chunk);
          }};
        const std::span<const irs::ColumnReader*> readers{
          arena.Allocate<const irs::ColumnReader*>(columns.size()),
          columns.size()};
        for (size_t i = 0; i != columns.size(); ++i) {
          readers[i] = irs::HotColumnReader::Make(
            db,
            irs::StagedColumn{
              .id = columns[i],
              .type = types[i],
              .chunks = irs::MakeChunks(
                arena, chunks.size(),
                [&](size_t c) {
                  return irs::WriteChunk{duckdb::Vector::Ref(chunks[c].data[i]),
                                         chunks[c].size()};
                }),
            },
            nullptr, arena);
        }
        return std::span<const irs::ColumnReader* const>{readers};
      }),
    std::make_unique<const irs::SegmentIndex>());
}

using Mapped = irs::ArenaFlatHashMap<uint64_t, irs::DocumentMaskBuilder>;
using FieldPatches =
  std::vector<irs::FieldPatch, irs::ArenaStlAllocator<irs::FieldPatch>>;

void Follow(const StoreVersion& state, uint64_t id,
            const irs::DocumentMask& docs, Mapped& out) {
  const auto* moved = FindMoved(state, id);
  SDB_ASSERT(!moved || !FindEntry(state, id));
  if (!moved) {
    out[id].Merge(docs);
    return;
  }
  for (const auto& map : moved->maps) {
    if (irs::DocumentMaskBuilder mapped; irs::MapDocs(map, docs, mapped)) {
      Follow(state, map.target, std::move(mapped).Finish(), out);
    }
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
  return absl::c_any_of(moved->maps, [&](const irs::DocMap& map) {
    if (map.mask && docs.Intersects(*map.mask)) {
      return true;
    }
    irs::DocumentMaskBuilder mapped;
    return irs::MapDocs(map, docs, mapped) &&
           Conflicting(state, FindEntry(state, map.target), map.target,
                       std::move(mapped).Finish(), snapshot);
  });
}

void MergeField(auto& fields, irs::field_id field,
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
void MapEntries(const irs::DocMap& map, std::span<const uint64_t> rows,
                const duckdb::Vector& values,
                irs::TrackedVector<irs::MappedRow>& mapped, Emit&& emit) {
  mapped.clear();
  irs::MapRows(map, rows, mapped);
  if (mapped.empty()) {
    return;
  }
  irs::TrackedVector<uint64_t> target_rows{mapped.get_allocator()};
  target_rows.reserve(mapped.size());
  irs::TrackedVector<duckdb::sel_t> picked{mapped.get_allocator()};
  picked.reserve(mapped.size());
  for (size_t k = 0; k < mapped.size(); ++k) {
    target_rows.push_back(mapped[k].row);
    picked.push_back(static_cast<duckdb::sel_t>(mapped[k].index));
  }
  const duckdb::SelectionVector sel{picked.data(), picked.size()};
  emit(std::span<const uint64_t>{target_rows},
       duckdb::Vector{values, sel, mapped.size()});
}

void FollowPatch(const StoreVersion& state, uint64_t id, irs::field_id field,
                 const duckdb::LogicalType& type,
                 std::span<const uint64_t> rows, const duckdb::Vector& values,
                 std::vector<SegmentPatch>& out,
                 irs::TrackedAllocator<> alloc) {
  const auto* moved = FindMoved(state, id);
  SDB_ASSERT(!moved || !FindEntry(state, id));
  if (!moved) {
    AddSegmentPatch(out, id, field, type, rows, values);
    return;
  }
  irs::TrackedVector<irs::MappedRow> mapped{alloc};
  for (const auto& map : moved->maps) {
    MapEntries(
      map, rows, values, mapped,
      [&](std::span<const uint64_t> target_rows, const duckdb::Vector& picked) {
        FollowPatch(state, map.target, field, type, target_rows, picked, out,
                    alloc);
      });
  }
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
  irs::LocalBudget budget;
  const irs::TrackedAllocator<> alloc{budget};
  auto buffers = irs::DuckAllocator(alloc);
  std::vector<SegmentPatch> result;
  std::vector<SegmentPatch> next;
  for (auto& patch : patches) {
    next.clear();
    if (Current(state, patch)) {
      next.push_back(std::move(patch));
    } else {
      for (const auto& [field, column] : patch.fields) {
        const auto entries = column->EntriesSince(nullptr, alloc, buffers);
        FollowPatch(state, patch.segment, field, column->Type(), entries.rows,
                    entries.values, next, alloc);
      }
    }
    MergeSegmentPatches(result, std::move(next));
  }
  return result;
}

void CarryEntries(irs::field_id field, const duckdb::LogicalType& type,
                  const irs::ColumnPatch::Entries& entries,
                  const irs::DocMap& map, auto& out,
                  irs::TrackedAllocator<> alloc) {
  irs::TrackedVector<irs::MappedRow> mapped{alloc};
  MapEntries(
    map, entries.rows, entries.values, mapped,
    [&](std::span<const uint64_t> target_rows, const duckdb::Vector& picked) {
      MergeField(out, field, type, target_rows, picked);
    });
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

bool DeletesAll(const irs::DocumentMask* deleted, const irs::DocumentMask& docs,
                irs::doc_id_t rows) {
  auto count = docs.Count();
  if (deleted) {
    count += deleted->Count();
    if (count < rows) {
      return false;
    }
    count -= deleted->AndCount(docs);
  }
  return count >= rows;
}

}  // namespace

void SlicePatches(std::span<const irs::FieldPatch> patches, uint64_t first,
                  uint64_t end, std::vector<irs::FieldPatch>& out) {
  irs::LocalBudget budget;
  const irs::TrackedAllocator<> alloc{budget};
  auto buffers = irs::DuckAllocator(alloc);
  for (const auto& [field, patch] : patches) {
    if (!patch->Overlaps(first, end)) {
      continue;
    }
    const auto entries = patch->EntriesSince(nullptr, alloc, buffers);
    const auto& rows = entries.rows;
    const auto begin = absl::c_lower_bound(rows, first) - rows.begin();
    const auto stop = absl::c_lower_bound(rows, end) - rows.begin();
    if (begin == stop) {
      continue;
    }
    irs::TrackedVector<uint64_t> sliced_rows{alloc};
    irs::TrackedVector<duckdb::sel_t> picked{alloc};
    picked.reserve(static_cast<size_t>(stop - begin));
    for (auto i = begin; i < stop; ++i) {
      picked.push_back(static_cast<duckdb::sel_t>(i));
      sliced_rows.push_back(rows[i] - first);
    }
    const duckdb::SelectionVector sel{picked.data(), picked.size()};
    MergeField(out, field, patch->Type(), sliced_rows,
               duckdb::Vector{entries.values, sel, sliced_rows.size()});
  }
}

bool Empty(const StoreDelta& delta) noexcept {
  return delta.drop.empty() && delta.drop_memory == 0 && delta.add.empty() &&
         delta.rows.empty() && delta.segments.empty() && delta.pieces.empty() &&
         !delta.manifest;
}

std::shared_ptr<StoreEntry> PieceEntry(irs::WrittenSegment piece,
                                       uint64_t first) {
  auto entry = std::make_shared<StoreEntry>();
  entry->segment = std::move(piece.segment);
  entry->deleted = std::move(piece.deleted);
  entry->deleted_bytes = entry->deleted ? entry->deleted->ByteSize() : 0;
  entry->first = first;
  entry->piece = true;
  return entry;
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
  const auto segments = _segments.View();
  if (_last >= segments.size() || segments[_last]->segment != segment) {
    const auto it = absl::c_find_if(segments, [&](const Segment* entry) {
      return entry->segment == segment;
    });
    _last = static_cast<size_t>(it - segments.begin());
    if (it == segments.end()) {
      _segments.push_back(_arena.Make<Segment>(
        segment,
        irs::containers::Fixed<irs::ColumnPatch::Builder>{
          _arena, _columns.size(), std::piecewise_construct,
          [&](size_t c) { return std::forward_as_tuple(_columns[c].type); }}));
    }
  }
  auto& columns = _segments.View()[_last]->columns;
  for (size_t c = 0; c != columns.size(); ++c) {
    columns[c].Add(rows, values(c));
  }
}

std::vector<SegmentPatch> SegmentPatchBuilder::Finish() && {
  std::vector<SegmentPatch> patches;
  patches.reserve(_segments.size());
  for (auto* building : _segments.View()) {
    auto& [segment, columns] = *building;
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
  _segments = irs::ArenaAppender<Segment*>{_arena};
  _arena.Rewind();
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
  irs::OwnedArena arena;
  const auto alloc = arena.Account();
  auto buffers = irs::DuckAllocator(alloc);
  const irs::containers::Fixed<irs::ColumnPatch::Entries> entries{
    arena, fields.size(), std::piecewise_construct, [&](size_t f) {
      return std::tuple{fields[f].patch->EntriesSince(nullptr, alloc, buffers)};
    }};
  std::vector<SegmentPatch> carried;
  for (const auto& map : maps) {
    if (map.source != source) {
      continue;
    }
    SegmentPatch target{.segment = map.target};
    for (size_t f = 0; f != fields.size(); ++f) {
      CarryEntries(fields[f].field, fields[f].patch->Type(), entries[f], map,
                   target.fields, alloc);
    }
    if (!target.fields.empty()) {
      carried.push_back(std::move(target));
    }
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
  {
    auto local = _arena.Local();
    Mapped removed{local};
    for (const auto& removal : removals) {
      for (const auto& group : removal->groups) {
        Follow(*_state, group.segment, group.docs, removed);
      }
    }
    _removed = {_arena.Allocate<Removal>(removed.size()), removed.size()};
    size_t i = 0;
    for (auto& [id, docs] : removed) {
      _removed[i++] = {
        .id = id,
        .docs = _arena.Make<irs::DocumentMask>(std::move(docs).Finish()),
      };
    }
    absl::c_sort(_removed, [](const Removal& lhs, const Removal& rhs) {
      return lhs.id < rhs.id;
    });
  }
  const auto segments = _state->Segments();
  _segments = {_arena.Allocate<Segment>(segments.size()), segments.size()};
  for (size_t i = 0; i != segments.size(); ++i) {
    _segments[i] = {
      .segment = &segments[i],
      .removed = Removed(segments[i].Id()),
    };
  }
  absl::c_sort(_segments, [](const Segment& lhs, const Segment& rhs) {
    return lhs.segment->Id() < rhs.segment->Id();
  });
}

const irs::DocumentMask* LiveSegments::Removed(uint64_t id) const noexcept {
  const auto it = absl::c_lower_bound(
    _removed, id,
    [](const Removal& removal, uint64_t key) { return removal.id < key; });
  return it != _removed.end() && it->id == id ? it->docs : nullptr;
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
      run = runs.Next(*entry) || run;
    } else {
      dirty += inline_bytes;
    }
  }
  _piece_bytes.store(bytes, std::memory_order_relaxed);
  _dirty_bytes.store(dirty, std::memory_order_relaxed);
  _merge_run.store(run, std::memory_order_relaxed);
}

std::shared_ptr<StoreVersion> Store::SameEntries() const {
  return std::make_shared<StoreVersion>(*Head().state);
}

irs::WrittenSegment Store::OpenSegment(const LoggedSegment& segment) const {
  irs::WrittenSegment opened;
  opened.segment = std::make_shared<const irs::Segment>(_segments, segment.rows,
                                                        segment.files);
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
  irs::OwnedArena arena;
  Mapped own_removed{arena};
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
    irs::LocalBudget budget;
    irs::TrackedVector<irs::FieldPatch> fields{irs::TrackedAllocator<>{budget}};
    if (committed) {
      fields.assign(committed->Fields().begin(), committed->Fields().end());
    }
    MergePatches(fields, it->fields);
    return std::make_shared<const irs::SegmentPatches>(fields);
  };
  auto view = std::make_unique<StoreVersion>();
  view->moved = state.moved;
  view->config = state.config;
  view->manifest = state.manifest;
  view->tick = state.tick;
  view->layout = state.layout;
  view->memory_end = state.memory_end;
  view->entries.reserve(state.entries.size() + own.segments.size() + 1);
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
    add_own(OwnRowsSegment(irs::DuckDBEngine::Instance().instance(),
                           own.rows_id, *own.rows, own.row_columns),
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
    }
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
  irs::OwnedArena arena;
  Mapped mapped{arena};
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
  irs::OwnedArena arena;
  Mapped removed{arena};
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
  irs::containers::FlatHashSet<uint64_t> own;
  irs::containers::FlatHashSet<uint64_t> dead;
  for (const auto& [segment, deleted] : commit.segments) {
    const auto id = segment->Id();
    const auto rows = segment->Docs();
    own.insert(id);
    if (const auto it = deletes.find(id);
        it != deletes.end() && DeletesAll(deleted.get(), *it->second, rows)) {
      dead.insert(id);
      continue;
    }
    delta.add.push_back({.files = segment->Files(), .rows = rows});
  }
  if (commit.piece.segment) {
    SDB_ASSERT(rows.chunks != 0);
    rows.first = state.memory_end;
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
      target = &piece(state.memory_end);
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

void Store::MergeAhead(duckdb::ClientContext& context,
                       StoreCommit& commit) const {
  irs::LocalBudget session{ConnectionContext::Get(context).Memory()};
  irs::TrackedVector<std::shared_ptr<const StoreEntry>> bases(
    commit.patches.size(), irs::TrackedAllocator<>{session});
  {
    absl::MutexLock lock{&_state_mutex};
    const auto& state = *Head().state;
    EntryIds ids;
    for (const auto& patch : commit.patches) {
      ids.push_back(patch.segment);
    }
    const EntryPositions positions{state.entries, std::move(ids)};
    for (size_t p = 0; p != commit.patches.size(); ++p) {
      if (const auto i = positions[commit.patches[p].segment];
          i != state.entries.size()) {
        bases[p] = state.entries[i];
      }
    }
  }
  const auto parallel = irs::On(context);
  parallel(commit.patches.size(), [&](size_t p) {
    auto& patch = commit.patches[p];
    irs::LocalBudget budget{irs::TrackedAllocator<>{session}};
    irs::TrackedVector<irs::FieldPatch> fields{irs::TrackedAllocator<>{budget}};
    const auto& base = bases[p];
    if (base && base->patches) {
      fields.assign(base->patches->Fields().begin(),
                    base->patches->Fields().end());
    }
    MergePatches(fields, patch.fields, parallel);
    patch.merged = std::make_shared<const irs::SegmentPatches>(fields);
    if (base) {
      patch.merged->Prepare(*base->segment);
    }
  });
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
  if (commit.piece.segment) {
    auto entry = PieceEntry(std::move(commit.piece), next->memory_end);
    next->memory_end += entry->Docs();
    entries.push_back(std::move(entry));
  }
  for (auto& segment : commit.segments) {
    entries.push_back(SegmentEntry(std::move(segment)));
  }
  struct EntryChange {
    size_t index = 0;
    std::vector<const irs::DocumentMask*> deletes;
    SegmentPatch* patch = nullptr;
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
  for (auto& patch : commit.patches) {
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
      SDB_ASSERT(change.patch->merged);
      entry->patches = std::move(change.patch->merged);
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
  irs::OwnedArena arena;
  const auto alloc = arena.Account();
  auto buffers = irs::DuckAllocator(alloc);
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  Replacement replacement{.added = std::move(added), .maps = std::move(maps)};
  auto& delta = replacement.delta;
  delta.drop_memory = memory_below;
  EntryIds ids{replaced.begin(), replaced.end()};
  for (const auto& map : replacement.maps) {
    ids.push_back(map.source);
  }
  const EntryPositions positions{state.entries, std::move(ids)};
  Mapped carried{arena};
  for (const auto& map : replacement.maps) {
    const auto* source = positions.Find(map.source);
    if (!source) {
      carried[map.target].AddRange(
        map.base,
        static_cast<irs::doc_id_t>(map.base + (map.rank_end - map.rank_begin)));
    } else if (source->deleted) {
      irs::MapDocs(map, *source->deleted, carried[map.target]);
    }
  }
  irs::ArenaFlatHashMap<uint64_t, FieldPatches> carried_patches{arena};
  irs::ArenaFlatHashMap<uint64_t,
                        irs::ArenaFlatHashMap<Tick, irs::DocumentMaskBuilder>>
    carried_rows{arena};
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
    for (const auto& [field, patch] : source->patches
                                        ? source->patches->Fields()
                                        : std::span<const irs::FieldPatch>{}) {
      const auto* since = FoldedPatch(folded[r], field);
      if (since == patch.get()) {
        continue;
      }
      const auto entries = patch->EntriesSince(since, alloc, buffers);
      if (entries.rows.empty()) {
        continue;
      }
      for (const auto& map : replacement.maps) {
        if (map.source == replaced[r]) {
          CarryEntries(
            field, patch->Type(), entries, map,
            carried_patches.try_emplace(map.target, arena).first->second,
            alloc);
        }
      }
    }
    for (const auto& entry : source->patched) {
      if (entry.tick <= oldest) {
        continue;
      }
      for (const auto& map : replacement.maps) {
        if (map.source == replaced[r]) {
          irs::MapDocs(map, *entry.Rows(),
                       carried_rows.try_emplace(map.target, arena)
                         .first->second[entry.tick]);
        }
      }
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
      entry->patches = std::make_shared<const irs::SegmentPatches>(it->second);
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
    delta.add.push_back(
      {.files = entry->segment->Files(), .rows = entry->Docs()});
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
  for (const auto& map : replacement.maps) {
    if (const auto it = sources.find(map.source); it != sources.end()) {
      it->second.maps.push_back(map);
    }
  }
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
    auto entry = std::make_shared<StoreEntry>(*next->entries[i]);
    entry->segment = entry->segment->Reopen();
    next->entries[i] = std::move(entry);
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
                    uint64_t memory_end,
                    std::shared_ptr<const FileManifest> manifest) {
  absl::MutexLock lock{&_state_mutex};
  auto next = std::make_shared<StoreVersion>(*Head().state);
  next->entries.assign(std::make_move_iterator(entries.begin()),
                       std::make_move_iterator(entries.end()));
  next->memory_end = memory_end;
  next->manifest = std::move(manifest);
  next->config = _config;
  CountPieces(*next);
  next->Seal(Head().state.get());
  _versions->ReplaceInitial(std::move(next));
}

}  // namespace sdb::search
