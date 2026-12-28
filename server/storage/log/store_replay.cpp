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

#include "server/storage/log/store_replay.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/size.hpp"
#include "server/storage/store.hpp"

namespace sdb::search {
namespace {

constexpr uint64_t kPieceRowsMin = uint64_t{kPieceFanIn} * STANDARD_VECTOR_SIZE;

}  // namespace

StoreReplay::Segment& StoreReplay::Find(uint64_t id) {
  const auto it = _segments.find(id);
  SDB_ENSURE(it != _segments.end(), "the WAL changes a missing segment ", id);
  return it->second;
}

uint64_t StoreReplay::FileBytes() const noexcept {
  uint64_t bytes = 0;
  for (const auto& [_, segment] : _segments) {
    bytes += irs::SegmentBytes(segment.logged.files.sizes);
  }
  return bytes;
}

void StoreReplay::KeepInsertionOrder(uint64_t place) {
  _replayed = true;
  _insertion_order = true;
  for (auto& [_, segment] : _segments) {
    segment.runs.assign(1, {.place = place});
    place += segment.logged.rows;
  }
}

uint64_t StoreReplay::MemoryEnd() const noexcept {
  auto memory_end = _memory_end;
  for (const auto& [_, segment] : _segments) {
    ForEachRun(segment.runs, segment.logged.rows,
               [&](uint64_t begin, uint64_t end, uint64_t place) {
                 memory_end = std::max(memory_end, place + (end - begin));
               });
  }
  return memory_end;
}

void StoreReplay::Drop(std::span<const uint64_t> segments,
                       uint64_t memory_below, irs::ChangedFiles& files) {
  _replayed = true;
  for (const auto id : segments) {
    _top = std::max(_top, id);
    const auto it = _segments.find(id);
    SDB_ENSURE(it != _segments.end(), "the WAL drops a missing segment ", id);
    files.Drop(it->second.logged.files);
    _segments.erase(it);
  }
  const auto kept = absl::c_find_if(_chunks, [&](const Chunk& chunk) {
    return chunk.first + chunk.rows->size() > memory_below;
  });
  _chunks.erase(_chunks.begin(), kept);
  SDB_ENSURE(_chunks.empty() || _chunks.front().first >= memory_below,
             "the WAL drops the in-memory rows below ", memory_below,
             ", inside the chunk of rows from ", _chunks.front().first);
}

void StoreReplay::Add(const irs::SegmentEntry& segment, RowRuns runs) {
  _replayed = true;
  const auto id = segment.Id();
  _top = std::max(_top, id);
  auto& added = _segments[id];
  added.logged = segment;
  added.runs = std::move(runs);
}

void StoreReplay::Append(
  uint64_t first,
  std::shared_ptr<const std::vector<connector::ColumnId>> columns,
  std::unique_ptr<duckdb::DataChunk> rows) {
  _replayed = true;
  SDB_ENSURE(first >= _memory_end, "the WAL appends rows at ", first,
             ", below the end of the rows before them at ", _memory_end);
  if (rows->size() == 0) {
    return;
  }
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
      const auto from = base + run.min;
      const auto to = base + run.max + 1;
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
          it->deleted.AddRange(begin - it->first, end - it->first);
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
  const Store& store, const Layout& layout) && {
  std::vector<std::shared_ptr<StoreEntry>> entries;
  entries.reserve(_segments.size() + _pieces.size());
  const auto finish = [&](std::shared_ptr<StoreEntry> entry,
                          irs::DocumentMaskBuilder& deleted,
                          std::vector<irs::FieldPatch>& patches) {
    if (!deleted.Empty()) {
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
    auto entry = store.SegmentEntry(
      {.written = std::move(segment.opened), .holds = layout.Holds()});
    SDB_ENSURE(entry->Id() == id && entry->Docs() == segment.logged.rows,
               "the WAL gives segment ", id, " ", segment.logged.rows,
               " rows, its files segment ", entry->Id(), " ", entry->Docs());
    if (_insertion_order) {
      entry->runs = std::make_shared<const RowRuns>(std::move(segment.runs));
    }
    finish(std::move(entry), segment.deleted, segment.patches);
  }
  for (auto& piece : _pieces) {
    const auto chunks = Chunks(piece);
    auto entry = store.PieceEntry(
      {.written = std::move(piece.written), .holds = layout.Holds()},
      chunks.front().first, layout, {});
    if (_insertion_order) {
      entry->runs = OneRun(entry->first);
    }
    irs::DocumentMaskBuilder deleted;
    uint32_t offset = 0;
    for (auto& chunk : chunks) {
      deleted.AddShifted(chunk.deleted, offset);
      offset += chunk.rows->size();
    }
    std::vector<irs::FieldPatch> patches;
    SlicePatches(_memory_patches, entry->first, entry->first + entry->Docs(),
                 patches);
    finish(std::move(entry), deleted, patches);
  }
  return entries;
}

}  // namespace sdb::search
