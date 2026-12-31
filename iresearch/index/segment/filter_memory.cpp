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

#include "iresearch/index/segment/filter_memory.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <utility>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace irs {
namespace {

constexpr auto kPieceRows = EmptyPlaces::kPieceRows;
constexpr uint64_t kVectorRows = 64 * kPieceRows;

template<typename Visit>
void VisitWords(uint64_t first, uint64_t last, Visit visit) {
  while (first < last) {
    const auto next = std::min(last, (first / 64 + 1) * 64);
    visit(first / 64, (~uint64_t{0} >> (64 - (next - first))) << (first % 64));
    first = next;
  }
}

uint64_t VectorsOf(uint64_t rows) noexcept {
  return math::DivCeil64(rows, kVectorRows);
}

uint64_t WordsOf(uint64_t rows) noexcept {
  return math::DivCeil64(VectorsOf(rows), 64);
}

bool Updates(std::span<const FilterOnColumn> filters) noexcept {
  return absl::c_any_of(filters, [](const FilterOnColumn& filter) {
    return filter.updates != nullptr;
  });
}

uint64_t UpdatedPieces(std::span<const FilterOnColumn> filters,
                       uint64_t vector) {
  static_assert(ColumnPatch::kChunkRows == kVectorRows);
  uint64_t pieces = 0;
  for (const auto& filter : filters) {
    const auto* rows =
      filter.updates ? filter.updates->FindChunk(vector) : nullptr;
    if (rows) {
      for (const auto row : rows->offsets) {
        pieces |= uint64_t{1} << (row / kPieceRows);
      }
    }
  }
  return pieces;
}

}  // namespace

EmptyPlaces::EmptyPlaces(uint64_t rows)
  : _vectors(WordsOf(rows)), _pieces(WordsOf(rows)) {}

EmptyPlaces::~EmptyPlaces() {
  for (auto& pieces : _pieces) {
    delete[] pieces.load(std::memory_order_relaxed);
  }
}

void EmptyPlaces::AddVectors(uint64_t word, uint64_t vectors) noexcept {
  if ((Vectors(word) & vectors) != vectors) {
    _vectors[word].fetch_or(vectors, std::memory_order_relaxed);
  }
}

void EmptyPlaces::AddPieces(uint64_t vector, uint64_t pieces) {
  if (pieces != ~uint64_t{0}) {
    auto& known = PiecesOf(vector / 64)[vector % 64];
    pieces |= known.load(std::memory_order_relaxed);
    known.store(pieces, std::memory_order_relaxed);
    if (pieces != ~uint64_t{0}) {
      return;
    }
  }
  AddVectors(vector / 64, uint64_t{1} << (vector % 64));
}

EmptyPlaces::Word* EmptyPlaces::PiecesOf(uint64_t word) {
  auto* pieces = _pieces[word].load(std::memory_order_acquire);
  if (!pieces) {
    auto fresh = std::make_unique<Word[]>(64);
    if (_pieces[word].compare_exchange_strong(pieces, fresh.get(),
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
      pieces = fresh.release();
    }
  }
  return pieces;
}

bool FilterMemory::CameBefore(uint64_t filters_hash) noexcept {
  static std::array<std::atomic<uint64_t>, 4096> last;
  return last[filters_hash % last.size()].exchange(
           filters_hash, std::memory_order_relaxed) == filters_hash;
}

bool FilterMemory::Entry::FollowsFrom(
  std::span<const FilterOnColumn> others) const {
  if (absl::c_none_of(others, [&](const FilterOnColumn& other) {
        return other.filter->hash == first_hash;
      })) {
    return false;
  }
  return absl::c_all_of(filters, [&](const Filter& known) {
    return absl::c_any_of(others, [&](const FilterOnColumn& other) {
      return known.filter->hash == other.filter->hash &&
             known.field == other.field &&
             absl::c_equal(known.path, other.path) &&
             known.filter->Equals(*other.filter);
    });
  });
}

bool FilterMemory::Entry::HasAll(std::span<const FilterOnColumn> others) const {
  return absl::c_all_of(others, [&](const FilterOnColumn& other) {
    return absl::c_any_of(filters, [&](const Filter& known) {
      return known.filter->hash == other.filter->hash &&
             known.field == other.field &&
             absl::c_equal(known.path, other.path);
    });
  });
}

uint64_t FilterMemory::Bytes(size_t filters, uint64_t rows) noexcept {
  return sizeof(Entry) + filters * sizeof(Filter) + sizeof(EmptyPlaces) +
         (VectorsOf(rows) + 2 * WordsOf(rows)) * sizeof(uint64_t);
}

bool FilterMemory::Fits(std::span<const FilterOnColumn> filters,
                        uint64_t rows) {
  return Bytes(filters.size(), rows) <= rows / 8 &&
         absl::c_all_of(filters, [](const FilterOnColumn& filter) {
           return filter.filter->Bytes() <= kMostFilterBytes;
         });
}

FilterMemory::Recalled FilterMemory::Recall(
  std::span<const FilterOnColumn> filters, uint64_t rows, NotesFor notes_for) {
  Recalled recalled;
  auto& [known, all_filters, notes] = recalled;
  const bool each = notes_for == NotesFor::EachFilter && filters.size() > 1;
  if (notes_for != NotesFor::Nothing) {
    notes.resize(each ? 1 + filters.size() : 1);
  }
  if (!Empty()) {
    const absl::MutexLock lock{&_mutex};
    for (auto& entry : _entries) {
      if (!entry.FollowsFrom(filters)) {
        continue;
      }
      entry.last_used = duckdb::TimePoint::Now();
      const bool any = entry.places->any.load(std::memory_order_relaxed);
      if (any) {
        known.push_back(entry.places);
      }
      if (entry.HasAll(filters)) {
        all_filters = any ? entry.places.get() : nullptr;
        if (!notes.empty()) {
          notes.front() = entry.places;
        }
      } else if (each && entry.filters.size() == 1) {
        const auto at = absl::c_find_if(filters, [&](const auto& filter) {
          return entry.HasAll({&filter, 1});
        });
        SDB_ASSERT(at != filters.end());
        notes[1 + (at - filters.begin())] = entry.places;
      }
    }
  }
  const auto complete = [](const Places& places) {
    return places && places->complete.load(std::memory_order_relaxed);
  };
  if (!notes.empty() && complete(notes.front())) {
    notes.clear();
  }
  for (size_t i = 0; i != notes.size(); ++i) {
    if (complete(notes[i])) {
      notes[i] = nullptr;
    } else if (!notes[i] &&
               Fits(i == 0 ? filters : filters.subspan(i - 1, 1), rows)) {
      notes[i] = std::make_shared<EmptyPlaces>(rows);
    }
  }
  if (known.empty() || !Updates(filters)) {
    return recalled;
  }
  auto still_empty = std::make_shared<EmptyPlaces>(rows);
  for (uint64_t vector = 0; vector != VectorsOf(rows); ++vector) {
    uint64_t pieces = 0;
    for (const auto& places : known) {
      pieces |= places->Pieces(vector);
    }
    if (pieces &= ~UpdatedPieces(filters, vector); pieces != 0) {
      still_empty->AddPieces(vector, pieces);
    }
  }
  all_filters = nullptr;
  known.assign(1, std::move(still_empty));
  return recalled;
}

void FilterMemory::Keep(std::span<const FilterOnColumn> filters,
                        const Places& places, uint64_t rows) {
  Entry entry{.first_hash = filters.front().filter->hash,
              .places = places,
              .bytes = Bytes(filters.size(), rows),
              .last_used = duckdb::TimePoint::Now()};
  entry.filters.reserve(filters.size());
  for (const auto& filter : filters) {
    entry.filters.push_back({
      .field = filter.field,
      .filter = filter.filter->Share(),
      .path = {filter.path.begin(), filter.path.end()},
    });
  }
  std::vector<Entry> dropped;
  const absl::MutexLock lock{&_mutex};
  if (absl::c_any_of(_entries, [&](const Entry& known) {
        return known.HasAll(filters) && known.FollowsFrom(filters);
      })) {
    return;
  }
  _bytes += entry.bytes;
  while (_bytes > rows / 8) {
    const auto oldest =
      absl::c_min_element(_entries, [](const Entry& left, const Entry& right) {
        return left.last_used < right.last_used;
      });
    _bytes -= oldest->bytes;
    dropped.push_back(std::move(*oldest));
    _entries.erase(oldest);
  }
  _entries.push_back(std::move(entry));
  _empty.store(false, std::memory_order_relaxed);
}

EmptyNotes::EmptyNotes(FilterMemory& memory,
                       std::span<const FilterOnColumn> filters,
                       const FilterMemory::Places& places,
                       uint64_t rows) noexcept
  : _memory{&memory},
    _filters{filters},
    _places{places ? &places : nullptr},
    _rows{rows},
    _updated{Updates(filters)} {}

EmptyPlaces& EmptyNotes::Open() {
  auto& places = **_places;
  if (!places.any.load(std::memory_order_relaxed) &&
      !places.any.exchange(true, std::memory_order_relaxed)) {
    _memory->Keep(_filters, *_places, _rows);
  }
  return places;
}

void EmptyNotes::AddPieces(uint64_t vector, uint64_t pieces) {
  if (_updated) {
    pieces &= ~UpdatedPieces(_filters, vector);
  }
  if (pieces != 0) {
    Open().AddPieces(vector, pieces);
  }
}

uint64_t EmptyNotes::WholePieces(uint64_t anchor, duckdb::idx_t span,
                                 const duckdb::SelectionVector& given,
                                 duckdb::idx_t count) const noexcept {
  if (span - count > span / kPieceRows || !IsVector(anchor, span)) {
    return 0;
  }
  const auto* const rows = given.data();
  uint64_t whole = 0;
  duckdb::idx_t at = 0;
  for (size_t piece = 0; piece * kPieceRows < span; ++piece) {
    const auto broken = GallopIndex(piece, span / kPieceRows, [&](size_t next) {
      const auto last = at + (next + 1 - piece) * kPieceRows - 1;
      return last < count && rows[last] == (next + 1) * kPieceRows - 1;
    });
    whole |= ((uint64_t{1} << (broken - piece)) - 1) << piece;
    at += (broken - piece) * kPieceRows;
    piece = broken;
    at += std::count_if(
      rows + at, rows + std::min<duckdb::idx_t>(at + kPieceRows, count),
      [&](auto row) { return row < (piece + 1) * kPieceRows; });
  }
  return whole;
}

void EmptyNotes::NoteVector(uint64_t vector, uint64_t whole,
                            const duckdb::SelectionVector& sel,
                            duckdb::idx_t passed) {
  const auto* const rows = sel.data();
  uint64_t matches = 0;
  for (duckdb::idx_t i = 0; i != passed; ++i) {
    matches |= uint64_t{1} << (rows[i] / kPieceRows);
  }
  AddPieces(vector, whole & ~matches);
}

void EmptyNotes::NoteBetween(uint64_t anchor, duckdb::idx_t span,
                             const duckdb::SelectionVector& sel,
                             duckdb::idx_t passed) {
  NoMatch(anchor, span);
  for (duckdb::idx_t i = 0; i != passed; ++i) {
    const auto row = anchor + sel.get_index(i);
    WritePieces(_begin, row);
    _begin = row + 1;
  }
}

void EmptyNotes::WritePieces(uint64_t begin, uint64_t end) {
  VisitWords(
    math::DivCeil64(begin, kPieceRows), end / kPieceRows,
    [&](uint64_t vector, uint64_t pieces) { AddPieces(vector, pieces); });
}

void EmptyNotes::Write() {
  if (_begin == _end) {
    return;
  }
  const auto end = _end == _rows ? VectorsOf(_rows) * kVectorRows : _end;
  const auto first = VectorsOf(_begin);
  const auto last = end / kVectorRows;
  if (first < last && !_updated) {
    auto& places = Open();
    VisitWords(first, last, [&](uint64_t word, uint64_t vectors) {
      places.AddVectors(word, vectors);
    });
    if (_notes_pieces) {
      WritePieces(_begin, first * kVectorRows);
      WritePieces(last * kVectorRows, end);
    }
  } else if (_updated || _notes_pieces) {
    WritePieces(_begin, end);
  }
  _begin = _end;
}

void EmptyRows::Recall(FilterMemory& memory,
                       std::vector<FilterOnColumn> filters, uint64_t rows,
                       NotesFor notes_for) {
  if (filters.empty()) {
    return;
  }
  _memory = &memory;
  _filters = std::move(filters);
  _rows = rows;
  _recalled = memory.Recall(_filters, rows, notes_for);
}

void EmptyRows::Complete() const {
  if (CountNotes() == 0 || !_recalled.notes.front()) {
    return;
  }
  const auto& places = _recalled.notes.front();
  places->complete.store(true, std::memory_order_relaxed);
  if (!places->any.load(std::memory_order_relaxed)) {
    _memory->Keep(_filters, places, _rows);
  }
}

EmptyNotes EmptyRows::Notes(size_t at) const noexcept {
  SDB_ASSERT(at < _recalled.notes.size() && at <= _filters.size());
  const std::span<const FilterOnColumn> filters{_filters};
  return {*_memory, at == 0 ? filters : filters.subspan(at - 1, 1),
          _recalled.notes[at], _rows};
}

uint64_t EmptyRows::Vectors(uint64_t word) const noexcept {
  uint64_t vectors = 0;
  for (const auto& places : _recalled.known) {
    vectors |= places->Vectors(word);
  }
  return vectors;
}

uint64_t EmptyRows::Pieces(uint64_t vector) const noexcept {
  uint64_t pieces = 0;
  for (const auto& places : _recalled.known) {
    pieces |= places->Pieces(vector);
  }
  if (pieces == ~uint64_t{0} && _recalled.all_filters) {
    _recalled.all_filters->AddVectors(vector / 64,
                                      uint64_t{1} << (vector % 64));
  }
  return pieces;
}

uint64_t EmptyRows::NextVector(uint64_t vector, uint64_t end) const noexcept {
  auto others = ~uint64_t{0} << (vector % 64);
  for (auto word = vector / 64; word * 64 < end; ++word) {
    others &= ~Vectors(word);
    if (others != 0) {
      return word * 64 + std::countr_zero(others);
    }
    others = ~uint64_t{0};
  }
  return end;
}

bool EmptyRows::Hold(uint64_t begin, uint64_t end) const noexcept {
  const auto vectors = VectorsOf(end);
  return end <= _rows && NextVector(begin / kVectorRows, vectors) >= vectors;
}

uint64_t EmptyRows::LiveUntil(uint64_t row) const noexcept {
  const auto vector = row / kVectorRows;
  const auto known = Vectors(vector / 64) >> (vector % 64);
  const auto live = known != 0 ? std::countr_zero(known) : 64 - vector % 64;
  return std::max(row, (vector + live) * kVectorRows);
}

uint64_t EmptyRows::SkipVectors(uint64_t row, uint64_t end) const noexcept {
  end = std::min(end, _rows);
  const auto vector = row / kVectorRows;
  const auto next = NextVector(vector, VectorsOf(end));
  return next == vector ? row : std::min(next * kVectorRows, end);
}

EmptyRows::Others EmptyRows::CountOthers(uint64_t begin,
                                         uint64_t end) const noexcept {
  Others rows;
  VisitWords(begin / kPieceRows, math::DivCeil64(end, kPieceRows),
             [&](uint64_t vector, uint64_t pieces) {
               const auto known = Pieces(vector);
               if (known != ~uint64_t{0}) {
                 rows.left_out += std::popcount(pieces & known) * kPieceRows;
                 rows.kept += std::popcount(pieces & ~known) * kPieceRows;
               }
             });
  return rows;
}

duckdb::idx_t EmptyRows::KeepOthers(uint64_t anchor, duckdb::idx_t span,
                                    duckdb::SelectionVector& sel,
                                    duckdb::idx_t count) const {
  const auto end = anchor + span;
  SDB_ASSERT(end <= _rows);
  constexpr uint64_t kPiecesWorthASelection = 8;
  const auto first_vector = anchor / kVectorRows;
  std::array<uint64_t, 2> live{};
  uint64_t empty = 0;
  VisitWords(anchor / kPieceRows, math::DivCeil64(end, kPieceRows),
             [&](uint64_t vector, uint64_t pieces) {
               const auto known = Pieces(vector) & pieces;
               live[vector - first_vector] = pieces & ~known;
               empty += std::popcount(known);
             });
  if (empty < kPiecesWorthASelection) {
    return count;
  }
  duckdb::idx_t kept = 0;
  if (count != span) {
    for (duckdb::idx_t i = 0; i != count; ++i) {
      const auto row = sel.get_index(i);
      const auto piece = (anchor + row) / kPieceRows;
      sel.set_index(kept, row);
      kept += live[piece / 64 - first_vector] >> (piece % 64) & 1;
    }
    return kept;
  }
  for (uint64_t at = 0; at != live.size(); ++at) {
    for (auto pieces = live[at]; pieces != 0; pieces &= pieces - 1) {
      const auto first =
        ((first_vector + at) * 64 + std::countr_zero(pieces)) * kPieceRows;
      const auto last = std::min(first + kPieceRows, end);
      for (auto row = std::max(first, anchor); row != last; ++row) {
        sel.set_index(kept++, row - anchor);
      }
    }
  }
  return kept;
}

}  // namespace irs
