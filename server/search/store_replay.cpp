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

#include "search/store_replay.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <duckdb/common/vector_size.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "search/store.h"

namespace sdb::search {
namespace {

constexpr uint64_t kPieceRowsMin = uint64_t{kPieceFanIn} * STANDARD_VECTOR_SIZE;

}  // namespace

StoreReplay::Segment& StoreReplay::Find(uint64_t id) {
  const auto it = _segments.find(id);
  SDB_ENSURE(it != _segments.end(), "the WAL changes a missing segment ", id);
  return it->second;
}

void StoreReplay::Drop(std::span<const uint64_t> segments,
                       uint64_t memory_below) {
  _replayed = true;
  for (const auto id : segments) {
    _top = std::max(_top, id);
    SDB_ENSURE(_segments.erase(id) != 0, "the WAL drops a missing segment ",
               id);
  }
  const auto kept = absl::c_find_if(_chunks, [&](const Chunk& chunk) {
    return chunk.first + chunk.rows->size() > memory_below;
  });
  _chunks.erase(_chunks.begin(), kept);
  SDB_ENSURE(_chunks.empty() || _chunks.front().first >= memory_below,
             "the WAL drops the in-memory rows below ", memory_below,
             ", inside the chunk of rows from ", _chunks.front().first);
}

void StoreReplay::Add(const LoggedSegment& segment) {
  _replayed = true;
  const auto id = segment.Id();
  _top = std::max(_top, id);
  _segments[id].logged = segment;
}

void StoreReplay::Append(
  duckdb::Catalog& catalog, uint64_t first,
  std::shared_ptr<const std::vector<connector::ColumnId>> columns,
  duckdb::unique_ptr<duckdb::DataChunk> rows) {
  _replayed = true;
  SDB_ENSURE(first >= _memory_end, "the WAL appends rows at ", first,
             ", below the end of the rows before them at ", _memory_end);
  if (rows->size() == 0) {
    return;
  }
  _catalog = &catalog;
  _memory_end = first + rows->size();
  _chunks.push_back(
    {.first = first, .rows = std::move(rows), .columns = std::move(columns)});
}

void StoreReplay::Delete(uint64_t segment, const irs::DocumentMask& docs) {
  _replayed = true;
  Find(segment).deleted.Merge(docs);
}

void StoreReplay::DeleteMemory(uint64_t base, const irs::DocumentMask& docs) {
  _replayed = true;
  irs::DocumentMask::Cursor cursor{docs};
  std::array<irs::MaskRun, 64> runs;
  while (const auto count = cursor.ReadRuns(runs)) {
    for (const auto& run : std::span{runs}.first(count)) {
      const auto from = base + run.min - irs::doc_limits::min();
      const auto to = base + run.max + 1 - irs::doc_limits::min();
      auto it = absl::c_upper_bound(
        _chunks, from,
        [](uint64_t row, const Chunk& chunk) { return row < chunk.first; });
      if (it != _chunks.begin()) {
        --it;
      }
      for (; it != _chunks.end() && it->first < to; ++it) {
        const auto begin = std::max(from, it->first);
        const auto end = std::min(to, it->first + it->rows->size());
        if (begin < end) {
          it->deleted.AddRange(static_cast<irs::doc_id_t>(
                                 begin - it->first + irs::doc_limits::min()),
                               static_cast<irs::doc_id_t>(
                                 end - it->first + irs::doc_limits::min()));
        }
      }
    }
  }
}

void StoreReplay::Update(uint64_t segment,
                         std::span<const irs::FieldPatch> patches) {
  _replayed = true;
  MergePatches(Find(segment).patches, patches);
}

void StoreReplay::UpdateMemory(std::span<const irs::FieldPatch> patches) {
  _replayed = true;
  MergePatches(_memory_patches, patches);
}

StoreReplay StoreReplay::Fork() {
  StoreReplay fork;
  for (auto& [id, segment] : _segments) {
    if (!segment.deleted.Empty()) {
      auto added = std::exchange(segment.deleted, {}).Finish();
      segment.base = std::make_shared<const irs::DocumentMask>(
        segment.base ? irs::DocumentMask::Union(segment.base, added)
                     : std::move(added));
    }
    fork._segments.try_emplace(id, Segment{
                                     .logged = segment.logged,
                                     .base = segment.base,
                                     .patches = segment.patches,
                                   });
  }
  fork._chunks.reserve(_chunks.size());
  for (const auto& chunk : _chunks) {
    auto rows = duckdb::make_uniq<duckdb::DataChunk>();
    rows->Initialize(duckdb::Allocator::DefaultAllocator(),
                     chunk.rows->GetTypes(), chunk.rows->size());
    chunk.rows->Copy(*rows);
    fork._chunks.push_back({
      .first = chunk.first,
      .rows = std::move(rows),
      .columns = chunk.columns,
      .deleted = chunk.deleted,
    });
  }
  fork._memory_patches = _memory_patches;
  fork._manifest = _manifest;
  fork._catalog = _catalog;
  fork._memory_end = _memory_end;
  fork._top = _top;
  fork._replayed = true;
  return fork;
}

std::vector<StoreReplay::Piece>& StoreReplay::Cut() {
  _pieces.clear();
  const auto live = [](const Chunk& chunk) {
    return chunk.deleted.Count() < chunk.rows->size();
  };
  uint64_t rows = 0;
  for (const auto& chunk : _chunks) {
    if (live(chunk)) {
      rows += chunk.rows->size();
    }
  }
  const auto pieces =
    std::clamp<uint64_t>(rows / kPieceRowsMin, 1, kPieceFanIn - 1);
  const auto target = (rows + pieces - 1) / pieces;
  Piece* open = nullptr;
  uint64_t taken = 0;
  uint64_t end = 0;
  for (size_t i = 0; i < _chunks.size(); ++i) {
    const auto& chunk = _chunks[i];
    if (!live(chunk)) {
      open = nullptr;
      continue;
    }
    if (!open || chunk.first != end || taken >= target ||
        taken + chunk.rows->size() > irs::doc_limits::kMaxDocs) {
      open = &_pieces.emplace_back(Piece{.begin = i});
      taken = 0;
    }
    open->end = i + 1;
    taken += chunk.rows->size();
    end = chunk.first + chunk.rows->size();
  }
  return _pieces;
}

std::vector<std::shared_ptr<StoreEntry>> StoreReplay::Entries(
  const Store& store) && {
  std::vector<std::shared_ptr<StoreEntry>> entries;
  entries.reserve(_segments.size() + _pieces.size());
  const auto finish = [&](std::shared_ptr<StoreEntry> entry,
                          const std::shared_ptr<const irs::DocumentMask>& base,
                          irs::DocumentMaskBuilder& deleted,
                          std::vector<irs::FieldPatch>& patches) {
    if (base) {
      if (entry->deleted) {
        deleted.Merge(*entry->deleted);
      }
      entry->deleted =
        deleted.Empty()
          ? base
          : std::make_shared<const irs::DocumentMask>(
              irs::DocumentMask::Union(base, std::move(deleted).Finish()));
    } else if (!deleted.Empty()) {
      if (entry->deleted) {
        deleted.Merge(*entry->deleted);
      }
      entry->deleted =
        std::make_shared<const irs::DocumentMask>(std::move(deleted).Finish());
    }
    if (entry->deleted && entry->deleted->Count() >= entry->Docs()) {
      return;
    }
    if (!patches.empty()) {
      entry->patches =
        std::make_shared<const irs::SegmentPatches>(std::move(patches));
    }
    entries.push_back(std::move(entry));
  };
  for (auto& [id, segment] : _segments) {
    SDB_ENSURE(segment.opened.segment, "segment ", id,
               " of the WAL was never opened");
    auto entry = store.SegmentEntry(std::move(segment.opened));
    SDB_ENSURE(entry->Id() == id && entry->Docs() == segment.logged.rows,
               "the WAL gives segment ", id, " ", segment.logged.rows,
               " rows, its files segment ", entry->Id(), " ", entry->Docs());
    finish(std::move(entry), segment.base, segment.deleted, segment.patches);
  }
  for (auto& piece : _pieces) {
    const auto chunks = Chunks(piece);
    auto entry = PieceEntry(std::move(piece.written), chunks.front().first);
    irs::DocumentMaskBuilder deleted;
    irs::doc_id_t offset = 0;
    for (auto& chunk : chunks) {
      deleted.AddShifted(chunk.deleted, offset);
      offset += static_cast<irs::doc_id_t>(chunk.rows->size());
    }
    std::vector<irs::FieldPatch> patches;
    SlicePatches(_memory_patches, entry->first, entry->first + entry->Docs(),
                 patches);
    finish(std::move(entry), nullptr, deleted, patches);
  }
  return entries;
}

}  // namespace sdb::search
