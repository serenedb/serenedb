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
#include <cstddef>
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
#include <limits>
#include <optional>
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

using Mapped =
  irs::containers::TrackedFlatHashMap<uint64_t, irs::DocumentMaskBuilder>;

struct TargetField {
  uint64_t target = 0;
  irs::field_id field = 0;

  auto operator<=>(const TargetField&) const = default;
};

template<typename H>
H AbslHashValue(H h, const TargetField& key) {
  return H::combine(std::move(h), key.target, key.field);
}

struct TargetTick {
  uint64_t target = 0;
  Tick tick = 0;

  auto operator<=>(const TargetTick&) const = default;
};

template<typename H>
H AbslHashValue(H h, const TargetTick& key) {
  return H::combine(std::move(h), key.target, key.tick);
}

template<typename Key, typename Map>
std::span<const Key> SortedKeys(irs::MemoryArena& arena, const Map& map) {
  const std::span<Key> keys{arena.Allocate<Key>(map.size()), map.size()};
  size_t i = 0;
  for (const auto& [key, value] : map) {
    keys[i++] = key;
  }
  absl::c_sort(keys);
  return keys;
}

template<typename Key>
std::span<const Key> OfTarget(std::span<const Key> keys, uint64_t target) {
  const auto begin = absl::c_lower_bound(
    keys, target, [](const Key& key, uint64_t id) { return key.target < id; });
  const auto end = absl::c_upper_bound(
    keys, target, [](uint64_t id, const Key& key) { return id < key.target; });
  return {begin, end};
}

template<typename Vector>
void ReserveMore(Vector& vector, size_t more) {
  const auto size = vector.size() + more;
  if (size > vector.capacity()) {
    vector.reserve(std::max(size, 2 * vector.capacity()));
  }
}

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
                 SegmentPatchList& out, irs::TrackedAllocator<> alloc) {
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

bool Current(const StoreVersion& state,
             const SegmentPatchList::Segment& patch) {
  return !FindMoved(state, patch.segment);
}

bool PatchesCurrent(const StoreVersion& state,
                    const SegmentPatchList& patches) {
  return absl::c_all_of(patches.Segments(),
                        [&](const SegmentPatchList::Segment& patch) {
                          return Current(state, patch);
                        });
}

SegmentPatchList FollowPatches(const StoreVersion& state,
                               const SegmentPatchList& patches,
                               irs::TrackedAllocator<> list) {
  const auto alloc = list;
  auto buffers = irs::DuckAllocator(alloc);
  SegmentPatchList result{list};
  for (size_t p = 0; p != patches.size(); ++p) {
    SegmentPatchList next{alloc};
    if (Current(state, patches[p])) {
      next.CopyFrom(patches, p);
    } else {
      for (const auto& [field, column] : patches.Fields(p)) {
        const auto entries = column->EntriesSince(nullptr, alloc, buffers);
        FollowPatch(state, patches[p].segment, field, column->Type(),
                    entries.rows, entries.values, next, alloc);
      }
    }
    MergeSegmentPatches(result, std::move(next));
  }
  return result;
}

std::shared_ptr<const irs::DocumentMask> RowsOf(const SegmentPatchList& patches,
                                                size_t i) {
  if (const auto rows = patches.Rows(i); rows.size() == 1) {
    return rows.front();
  }
  return std::make_shared<const irs::DocumentMask>(PatchedDocs(patches, i));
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
  irs::LocalBudget budget{irs::gRootBudget};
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

void SegmentPatchList::clear() noexcept {
  _segments.clear();
  _fields.clear();
  _staged.clear();
  _rows.clear();
}

size_t SegmentPatchList::Find(uint64_t segment) const noexcept {
  return static_cast<size_t>(absl::c_find_if(_segments,
                                             [&](const Segment& entry) {
                                               return entry.segment == segment;
                                             }) -
                             _segments.begin());
}

size_t SegmentPatchList::Add(uint64_t segment, bool same_rows) {
  _segments.push_back({
    .segment = segment,
    .same_rows = same_rows,
    .fields_end = _fields.size(),
    .rows_end = _rows.size(),
  });
  return _segments.size() - 1;
}

void SegmentPatchList::AddField(irs::FieldPatch field) {
  SDB_ASSERT(!_segments.empty());
  SDB_ASSERT(Fields(_segments.size() - 1).empty() ||
             Fields(_segments.size() - 1).back().field < field.field);
  ReserveMore(_fields, 1);
  ReserveMore(_staged, 1);
  _fields.push_back(std::move(field));
  _staged.emplace_back();
  ++_segments.back().fields_end;
}

template<typename From>
void SegmentPatchList::Push(From&& from, size_t i) {
  auto& source = from._segments[i];
  const auto fields_begin = from.FieldsBegin(i);
  const auto fields = source.fields_end - fields_begin;
  const auto rows_begin = from.RowsBegin(i);
  const auto rows = source.rows_end - rows_begin;
  ReserveMore(_segments, 1);
  ReserveMore(_fields, fields);
  ReserveMore(_staged, fields);
  ReserveMore(_rows, rows);
  _segments.push_back({
    .segment = source.segment,
    .same_rows = source.same_rows,
    .merged = std::forward_like<From>(source.merged),
    .fields_end = _fields.size() + fields,
    .rows_end = _rows.size() + rows,
  });
  for (size_t f = fields_begin; f != source.fields_end; ++f) {
    _fields.push_back(std::forward_like<From>(from._fields[f]));
    _staged.push_back(std::forward_like<From>(from._staged[f]));
  }
  for (size_t r = rows_begin; r != source.rows_end; ++r) {
    _rows.push_back(std::forward_like<From>(from._rows[r]));
  }
}

void SegmentPatchList::CopyFrom(const SegmentPatchList& from, size_t i) {
  Push(from, i);
}

void SegmentPatchList::MoveFrom(SegmentPatchList& from, size_t i) {
  Push(std::move(from), i);
}

const irs::ColumnPatch* SegmentPatchList::FindField(
  size_t i, irs::field_id field) const noexcept {
  const auto fields = Fields(i);
  const auto it = absl::c_lower_bound(
    fields, field, [](const irs::FieldPatch& entry, irs::field_id id) {
      return entry.field < id;
    });
  return it != fields.end() && it->field == field ? it->patch.get() : nullptr;
}

void SegmentPatchList::PutField(size_t i, irs::field_id field,
                                std::shared_ptr<const irs::ColumnPatch> patch) {
  const auto begin = FieldsBegin(i);
  const auto fields = Fields(i);
  const auto at =
    begin +
    static_cast<size_t>(
      absl::c_lower_bound(fields, field,
                          [](const irs::FieldPatch& entry, irs::field_id id) {
                            return entry.field < id;
                          }) -
      fields.begin());
  if (at != _segments[i].fields_end && _fields[at].field == field) {
    _fields[at].patch = std::move(patch);
    _staged[at] = nullptr;
    return;
  }
  ReserveMore(_fields, 1);
  ReserveMore(_staged, 1);
  _fields.insert(_fields.begin() + static_cast<ptrdiff_t>(at),
                 {.field = field, .patch = std::move(patch)});
  _staged.emplace(_staged.begin() + static_cast<ptrdiff_t>(at));
  for (auto it = _segments.begin() + static_cast<ptrdiff_t>(i);
       it != _segments.end(); ++it) {
    ++it->fields_end;
  }
}

void SegmentPatchList::MergeField(size_t i, irs::field_id field,
                                  const duckdb::LogicalType& type,
                                  std::span<const uint64_t> rows,
                                  const duckdb::Vector& values) {
  PutField(i, field,
           irs::ColumnPatch::Merge(FindField(i, field), type, rows, values));
}

void SegmentPatchList::MergeFields(size_t i,
                                   std::span<const irs::FieldPatch> added,
                                   irs::Parallel parallel) {
  for (const auto& [field, patch] : added) {
    PutField(i, field,
             irs::ColumnPatch::Merge(FindField(i, field), *patch, parallel));
  }
}

void SegmentPatchList::ClearStaged(size_t i) noexcept {
  for (auto& staged : Staged(i)) {
    staged = nullptr;
  }
}

void SegmentPatchList::AddRows(
  size_t i, std::span<const std::shared_ptr<const irs::DocumentMask>> rows) {
  ReserveMore(_rows, rows.size());
  _rows.insert(_rows.begin() + static_cast<ptrdiff_t>(_segments[i].rows_end),
               rows.begin(), rows.end());
  for (auto it = _segments.begin() + static_cast<ptrdiff_t>(i);
       it != _segments.end(); ++it) {
    it->rows_end += rows.size();
  }
}

void SegmentPatchList::ClearRows(size_t i) {
  const auto begin = RowsBegin(i);
  const auto count = _segments[i].rows_end - begin;
  _rows.erase(_rows.begin() + static_cast<ptrdiff_t>(begin),
              _rows.begin() + static_cast<ptrdiff_t>(begin + count));
  for (auto it = _segments.begin() + static_cast<ptrdiff_t>(i);
       it != _segments.end(); ++it) {
    it->rows_end -= count;
  }
}

void SegmentPatchList::UniteRows(irs::Parallel parallel) {
  irs::TrackedVector<std::shared_ptr<const irs::DocumentMask>> united(
    _segments.size(), Allocator());
  parallel(_segments.size(), [&](size_t p) {
    const auto rows = Rows(p);
    if (rows.size() == 1) {
      united[p] = rows.front();
      return;
    }
    if (rows.empty()) {
      united[p] =
        std::make_shared<const irs::DocumentMask>(PatchedDocs(*this, p));
      return;
    }
    irs::DocumentMaskBuilder docs;
    for (const auto& part : rows) {
      docs.Merge(*part);
    }
    united[p] = std::make_shared<const irs::DocumentMask>(
      std::move(docs).Finish(irs::DocumentMaskBuilder::kCanonical));
  });
  _rows = std::move(united);
  for (size_t p = 0; p != _segments.size(); ++p) {
    _segments[p].rows_end = p + 1;
  }
}

void SegmentPatchList::Erase(size_t i) {
  const auto fields_begin = FieldsBegin(i);
  const auto fields = _segments[i].fields_end - fields_begin;
  const auto rows_begin = RowsBegin(i);
  const auto rows = _segments[i].rows_end - rows_begin;
  _fields.erase(
    _fields.begin() + static_cast<ptrdiff_t>(fields_begin),
    _fields.begin() + static_cast<ptrdiff_t>(fields_begin + fields));
  _staged.erase(
    _staged.begin() + static_cast<ptrdiff_t>(fields_begin),
    _staged.begin() + static_cast<ptrdiff_t>(fields_begin + fields));
  _rows.erase(_rows.begin() + static_cast<ptrdiff_t>(rows_begin),
              _rows.begin() + static_cast<ptrdiff_t>(rows_begin + rows));
  _segments.erase(_segments.begin() + static_cast<ptrdiff_t>(i));
  for (auto it = _segments.begin() + static_cast<ptrdiff_t>(i);
       it != _segments.end(); ++it) {
    it->fields_end -= fields;
    it->rows_end -= rows;
  }
}

void SegmentPatchList::Keep(absl::FunctionRef<bool(size_t i)> drop,
                            SegmentPatchList* into) {
  SegmentPatchList kept{Allocator()};
  for (size_t i = 0; i != _segments.size(); ++i) {
    if (!drop(i)) {
      kept.CopyFrom(*this, i);
    } else if (into) {
      into->CopyFrom(*this, i);
    }
  }
  *this = std::move(kept);
}

void SegmentPatchList::EraseIf(absl::FunctionRef<bool(size_t i)> erase) {
  Keep(erase, nullptr);
}

void SegmentPatchList::TakeIf(absl::FunctionRef<bool(size_t i)> take,
                              SegmentPatchList& into) {
  Keep(take, &into);
}

void AddSegmentPatch(SegmentPatchList& patches, uint64_t segment,
                     irs::field_id field, const duckdb::LogicalType& type,
                     std::span<const uint64_t> rows,
                     const duckdb::Vector& values) {
  auto i = patches.Find(segment);
  if (i == patches.size()) {
    i = patches.Add(segment, false);
  }
  patches.MergeField(i, field, type, rows, values);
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

SegmentPatchList SegmentPatchBuilder::Finish(irs::TrackedAllocator<> alloc) && {
  SegmentPatchList patches{alloc};
  irs::TrackedVector<size_t> order(_columns.size(), alloc);
  for (size_t c = 0; c != order.size(); ++c) {
    order[c] = c;
  }
  absl::c_sort(order, [&](size_t lhs, size_t rhs) {
    return _columns[lhs].field < _columns[rhs].field;
  });
  for (auto& [segment, columns] : _segments) {
    patches.Add(segment, true);
    for (const auto c : order) {
      patches.AddField(
        {.field = _columns[c].field, .patch = std::move(columns[c]).Finish()});
    }
  }
  _segments.clear();
  _last = 0;
  return patches;
}

irs::DocumentMask PatchedDocs(const SegmentPatchList& patches, size_t i) {
  irs::DocumentMaskBuilder docs;
  for (const auto& [field, column] : patches.Fields(i)) {
    column->AddRows(docs);
    if (patches[i].same_rows) {
      break;
    }
  }
  return std::move(docs).Finish(irs::DocumentMaskBuilder::kCanonical);
}

SegmentPatchList ResolvePatches(const StoreVersion& state,
                                SegmentPatchList&& patches) {
  if (PatchesCurrent(state, patches)) {
    return std::move(patches);
  }
  return FollowPatches(state, patches, patches.Allocator());
}

void MergeSegmentPatches(SegmentPatchList& into, SegmentPatchList&& added) {
  for (size_t a = 0; a != added.size(); ++a) {
    const auto i = into.Find(added[a].segment);
    if (i == into.size()) {
      into.MoveFrom(added, a);
      continue;
    }
    auto& target = into[i];
    target.same_rows = target.same_rows && added[a].same_rows &&
                       absl::c_equal(into.Fields(i), added.Fields(a),
                                     [](const auto& lhs, const auto& rhs) {
                                       return lhs.field == rhs.field;
                                     });
    if (target.same_rows && !into.Rows(i).empty() && !added.Rows(a).empty()) {
      into.AddRows(i, added.Rows(a));
    } else {
      into.ClearRows(i);
    }
    into.ClearStaged(i);
    into.MergeFields(i, added.Fields(a));
  }
}

void CarrySegmentPatches(SegmentPatchList& patches, uint64_t source,
                         std::span<const irs::DocMap> maps) {
  const auto s = patches.Find(source);
  if (s == patches.size()) {
    return;
  }
  const auto alloc = patches.Allocator();
  auto buffers = irs::DuckAllocator(alloc);
  SegmentPatchList carried{alloc};
  for (const auto& map : maps) {
    if (map.source == source) {
      carried.Add(map.target, false);
    }
  }
  irs::TrackedVector<irs::MappedRow> mapped{alloc};
  for (const auto& [field, patch] : patches.Fields(s)) {
    const auto entries = patch->EntriesSince(nullptr, alloc, buffers);
    size_t target = 0;
    for (const auto& map : maps) {
      if (map.source != source) {
        continue;
      }
      MapEntries(map, entries.rows, entries.values, mapped,
                 [&](std::span<const uint64_t> target_rows,
                     const duckdb::Vector& picked) {
                   carried.MergeField(target, field, patch->Type(), target_rows,
                                      picked);
                 });
      ++target;
    }
  }
  patches.Erase(s);
  for (auto i = carried.size(); i-- != 0;) {
    if (carried.Fields(i).empty()) {
      carried.Erase(i);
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
  std::span<const std::shared_ptr<const irs::DocRemoval>> removals,
  irs::TrackedAllocator<> alloc)
  : _state{std::move(state)}, _removed{alloc}, _segments{alloc} {
  {
    Mapped removed{alloc};
    for (const auto& removal : removals) {
      for (const auto& group : removal->groups) {
        Follow(*_state, group.segment, group.docs, removed);
      }
    }
    _removed.reserve(removed.size());
    for (auto& [id, docs] : removed) {
      _removed.push_back({.id = id, .docs = std::move(docs).Finish()});
    }
    absl::c_sort(_removed, [](const Removal& lhs, const Removal& rhs) {
      return lhs.id < rhs.id;
    });
  }
  const auto segments = _state->Segments();
  _segments.reserve(segments.size());
  for (const auto& segment : segments) {
    _segments.push_back({
      .segment = &segment,
      .removed = Removed(segment.Id()),
    });
  }
  absl::c_sort(_segments, [](const Segment& lhs, const Segment& rhs) {
    return lhs.segment->Id() < rhs.segment->Id();
  });
}

const irs::DocumentMask* LiveSegments::Removed(uint64_t id) const noexcept {
  const auto it = absl::c_lower_bound(
    _removed, id,
    [](const Removal& removal, uint64_t key) { return removal.id < key; });
  return it != _removed.end() && it->id == id ? &it->docs : nullptr;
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

std::unique_ptr<const StoreVersion> Store::View(
  const StoreVersion& state, const OwnWrites& own,
  irs::TrackedAllocator<> alloc) const {
  SDB_ASSERT(HasOwn(own));
  return Build(state, own, Scope::All, alloc);
}

StoreRead Store::Read(const OwnWrites& own,
                      irs::TrackedAllocator<> alloc) const {
  StoreRead read{.state = State()};
  if (HasOwn(own)) {
    read.own = Build(*read.state, own, Scope::All, alloc);
  }
  return read;
}

std::unique_ptr<const StoreVersion> Store::ColdView() const {
  irs::LocalBudget budget{irs::gRootBudget};
  return Build(*State(), {}, Scope::Cold, irs::TrackedAllocator<>{budget});
}

std::unique_ptr<const StoreVersion> Store::Build(
  const StoreVersion& state, const OwnWrites& own, Scope scope,
  irs::TrackedAllocator<> alloc) const {
  Mapped own_removed{alloc};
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
  std::optional<SegmentPatchList> followed;
  const auto* own_patches = own.patches;
  if (own_patches && !PatchesCurrent(state, *own_patches)) {
    own_patches = &followed.emplace(FollowPatches(state, *own_patches, alloc));
  }
  const auto with_patches =
    [&](uint64_t id,
        const std::shared_ptr<const irs::SegmentPatches>& committed)
    -> std::shared_ptr<const irs::SegmentPatches> {
    if (!own_patches) {
      return committed;
    }
    const auto i = own_patches->Find(id);
    if (i == own_patches->size()) {
      return committed;
    }
    irs::TrackedVector<irs::FieldPatch> fields{alloc};
    if (committed) {
      fields.assign(committed->Fields().begin(), committed->Fields().end());
    }
    MergePatches(fields, own_patches->Fields(i));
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
  irs::LocalBudget budget{irs::gRootBudget};
  const auto cold =
    Build(*state, {}, Scope::Cold, irs::TrackedAllocator<>{budget});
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
  const std::shared_ptr<const irs::DocRemoval>& removal,
  irs::TrackedAllocator<> alloc) const {
  const auto state = State();
  const bool current = absl::c_all_of(removal->groups, [&](const auto& group) {
    return !FindMoved(*state, group.segment);
  });
  if (current) {
    return removal;
  }
  Mapped mapped{alloc};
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

SegmentPatchList Store::Resolve(SegmentPatchList&& patches) const {
  return ResolvePatches(*State(), std::move(patches));
}

StoreDelta Store::CommitDelta(const StoreCommit& commit, LoggedRows&& rows,
                              irs::TrackedAllocator<> alloc) const {
  absl::MutexLock lock{&_state_mutex};
  const auto& state = *Head().state;
  StoreDelta delta;
  irs::containers::FlatHashMap<uint64_t,
                               std::shared_ptr<const irs::DocumentMask>>
    deletes;
  Mapped removed{alloc};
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
  for (const auto& patch : commit.patches.Segments()) {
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
  for (size_t p = 0; p != commit.patches.size(); ++p) {
    const auto& patch = commit.patches[p];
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
    const auto rows = commit.patches.Rows(p);
    target->patched =
      target->patches.empty() && patch.same_rows && rows.size() == 1
        ? rows.front()
        : nullptr;
    if (const auto staged = commit.patches.Staged(p);
        absl::c_any_of(staged, [](const auto& packed) {
          return static_cast<bool>(packed);
        })) {
      target->staged.resize(target->patches.size());
      absl::c_copy(staged, std::back_inserter(target->staged));
    }
    absl::c_copy(commit.patches.Fields(p), std::back_inserter(target->patches));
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
    for (const auto& patch : commit.patches.Segments()) {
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
    MergePatches(fields, commit.patches.Fields(p), parallel);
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
  constexpr size_t kNoPatch = std::numeric_limits<size_t>::max();
  struct EntryChange {
    size_t index = 0;
    std::vector<const irs::DocumentMask*> deletes;
    size_t patch = kNoPatch;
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
  for (const auto& patch : commit.patches.Segments()) {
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
  for (size_t p = 0; p != commit.patches.size(); ++p) {
    if (const auto i = positions[commit.patches[p].segment];
        i != entries.size()) {
      auto& entry = change(i);
      SDB_ASSERT(entry.patch == kNoPatch);
      entry.patch = p;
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
    if (change.patch != kNoPatch) {
      auto& patch = commit.patches[change.patch];
      SDB_ASSERT(patch.merged);
      entry->patches = std::move(patch.merged);
      if (change.index < committed) {
        entry->patched.emplace_back(tick, RowsOf(commit.patches, change.patch));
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
  irs::LocalBudget budget{irs::gRootBudget};
  irs::MemoryArena arena{budget};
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
  Mapped carried{alloc};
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
  irs::ArenaFlatHashMap<TargetField, std::shared_ptr<const irs::ColumnPatch>>
    carried_patches{arena};
  irs::ArenaFlatHashMap<TargetTick, irs::DocumentMaskBuilder> carried_rows{
    arena};
  irs::TrackedVector<irs::MappedRow> mapped{alloc};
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
        if (map.source != replaced[r]) {
          continue;
        }
        MapEntries(map, entries.rows, entries.values, mapped,
                   [&](std::span<const uint64_t> target_rows,
                       const duckdb::Vector& picked) {
                     auto& carried_patch = carried_patches[TargetField{
                       .target = map.target, .field = field}];
                     carried_patch = irs::ColumnPatch::Merge(
                       carried_patch.get(), patch->Type(), target_rows, picked);
                   });
      }
    }
    for (const auto& entry : source->patched) {
      if (entry.tick <= oldest) {
        continue;
      }
      for (const auto& map : replacement.maps) {
        if (map.source == replaced[r]) {
          irs::MapDocs(
            map, *entry.Rows(),
            carried_rows[TargetTick{.target = map.target, .tick = entry.tick}]);
        }
      }
    }
  }
  const auto patch_keys = SortedKeys<TargetField>(arena, carried_patches);
  const irs::containers::Fixed<irs::FieldPatch> carried_fields{
    arena, patch_keys.size(), [&](irs::FieldPatch& out, size_t k) {
      out = {
        .field = patch_keys[k].field,
        .patch = std::move(carried_patches.find(patch_keys[k])->second),
      };
    }};
  const auto row_keys = SortedKeys<TargetTick>(arena, carried_rows);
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
    if (const auto keys = OfTarget(patch_keys, entry->Id()); !keys.empty()) {
      SDB_ASSERT(!entry->patches);
      entry->patches = std::make_shared<const irs::SegmentPatches>(
        std::span<const irs::FieldPatch>{carried_fields}.subspan(
          static_cast<size_t>(keys.data() - patch_keys.data()), keys.size()));
    }
    for (const auto& key : OfTarget(row_keys, entry->Id())) {
      if (auto& rows = carried_rows.find(key)->second; !rows.Empty()) {
        entry->patched.emplace_back(
          key.tick,
          std::make_shared<const irs::DocumentMask>(
            std::move(rows).Finish(irs::DocumentMaskBuilder::kCanonical)));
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
