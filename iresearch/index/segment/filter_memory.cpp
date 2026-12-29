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
#include <mutex>
#include <utility>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace irs {
namespace {

constexpr auto kPieceRows = FilterMemory::kPieceRows;

template<typename Visit>
void VisitWords(uint64_t first, uint64_t last, Visit visit) {
  while (first < last) {
    const auto next = std::min(last, (first / 64 + 1) * 64);
    visit(first / 64, (~uint64_t{0} >> (64 - (next - first))) << (first % 64));
    first = next;
  }
}

uint64_t Vectors(uint64_t rows) noexcept {
  return math::DivCeil64(rows, 64 * kPieceRows);
}

uint64_t Words(uint64_t rows) noexcept {
  return Vectors(rows) + math::DivCeil64(Vectors(rows), 64);
}

void AddPieces(std::atomic<uint64_t>* words, uint64_t rows, uint64_t vector,
               uint64_t pieces) noexcept {
  auto& known = words[vector];
  if ((known.load(std::memory_order_relaxed) & pieces) != pieces &&
      (known.fetch_or(pieces, std::memory_order_relaxed) | pieces) ==
        ~uint64_t{0}) {
    words[Vectors(rows) + vector / 64].fetch_or(uint64_t{1} << (vector % 64),
                                                std::memory_order_relaxed);
  }
}

uint64_t UpdatedPieces(std::span<const FilterOnColumn> filters, uint64_t word) {
  static_assert(ColumnPatch::kChunkRows == 64 * kPieceRows);
  uint64_t pieces = 0;
  for (const auto& filter : filters) {
    const auto* rows =
      filter.updates ? filter.updates->FindChunk(word) : nullptr;
    if (rows) {
      for (const auto row : rows->offsets) {
        pieces |= uint64_t{1} << (row / kPieceRows);
      }
    }
  }
  return pieces;
}

}  // namespace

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

FilterMemory::Known FilterMemory::Recall(
  std::span<const FilterOnColumn> filters, uint64_t rows) {
  Known known;
  if (Empty()) {
    return known;
  }
  {
    const absl::MutexLock lock{&_mutex};
    for (auto& entry : _entries) {
      if (entry.FollowsFrom(filters)) {
        entry.last_used = duckdb::TimePoint::Now();
        known.entries.push_back(entry.pieces);
        if (entry.HasAll(filters)) {
          known.all_filters = entry.pieces.get();
        }
      }
    }
  }
  if (known.entries.empty() || absl::c_none_of(filters, [](const auto& filter) {
        return filter.updates;
      })) {
    return known;
  }
  auto still_empty = std::make_shared<std::atomic<uint64_t>[]>(Words(rows));
  for (uint64_t vector = 0; vector != Vectors(rows); ++vector) {
    AddPieces(still_empty.get(), rows, vector,
              known.Union(vector) & ~UpdatedPieces(filters, vector));
  }
  known.all_filters = nullptr;
  known.entries.assign(1, std::move(still_empty));
  return known;
}

bool FilterMemory::Remember(std::span<const FilterOnColumn> filters,
                            uint64_t rows, Pieces& pieces) {
  const std::unique_lock lock{_mutex, std::try_to_lock};
  if (!lock) {
    return false;
  }
  const auto known = absl::c_find_if(_entries, [&](const Entry& entry) {
    return entry.HasAll(filters) && entry.FollowsFrom(filters);
  });
  if (known != _entries.end()) {
    pieces = known->pieces;
    return true;
  }
  const auto words = Words(rows);
  Entry entry{.first_hash = filters.front().filter->hash,
              .bytes = sizeof(Entry) + filters.size() * sizeof(Filter) +
                       words * sizeof(uint64_t),
              .last_used = duckdb::TimePoint::Now()};
  const auto limit = rows / 8;
  if (entry.bytes > limit ||
      absl::c_any_of(filters, [](const FilterOnColumn& filter) {
        return filter.filter->Bytes() > kMostFilterBytes;
      })) {
    return true;
  }
  entry.filters.reserve(filters.size());
  for (const auto& filter : filters) {
    entry.filters.push_back({
      .field = filter.field,
      .filter = filter.filter->Share(),
      .path = {filter.path.begin(), filter.path.end()},
    });
  }
  entry.pieces = std::make_shared<std::atomic<uint64_t>[]>(words);
  pieces = entry.pieces;
  _bytes += entry.bytes;
  while (_bytes > limit) {
    const auto oldest =
      absl::c_min_element(_entries, [](const Entry& left, const Entry& right) {
        return left.last_used < right.last_used;
      });
    _bytes -= oldest->bytes;
    _entries.erase(oldest);
  }
  _entries.push_back(std::move(entry));
  _empty.store(false, std::memory_order_relaxed);
  return true;
}

void EmptyRows::Recall(FilterMemory& memory,
                       std::span<const FilterOnColumn> filters, uint64_t rows,
                       bool records) {
  _records = records ? &memory : nullptr;
  _known = memory.Recall(filters, rows);
  _rows = _known.entries.empty() ? 0 : rows;
}

uint64_t EmptyRows::Word(uint64_t vector) const noexcept {
  const auto pieces = _known.Union(vector);
  if (pieces == ~uint64_t{0} && _known.all_filters) {
    AddPieces(_known.all_filters, _rows, vector, pieces);
  }
  return pieces;
}

uint64_t EmptyRows::NextVector(uint64_t vector, uint64_t end) const noexcept {
  auto others = ~uint64_t{0} << (vector % 64);
  for (auto word = vector / 64; word * 64 < end; ++word) {
    others &= ~_known.Union(Vectors(_rows) + word);
    if (others != 0) {
      return word * 64 + std::countr_zero(others);
    }
    others = ~uint64_t{0};
  }
  return end;
}

uint64_t EmptyRows::Next(uint64_t row, uint64_t end) const noexcept {
  if (row >= end) {
    return row;
  }
  const auto piece = row / kPieceRows;
  const auto vectors = Vectors(end);
  auto vector = piece / 64;
  auto others = ~Word(vector) & (~uint64_t{0} << (piece % 64));
  while (others == 0) {
    vector = NextVector(vector + 1, vectors);
    if (vector >= vectors) {
      return end;
    }
    others = ~Word(vector);
  }
  const auto next = vector * 64 + std::countr_zero(others);
  return next == piece ? row : std::min(next * kPieceRows, end);
}

uint64_t EmptyRows::SkipVectors(uint64_t row, uint64_t end) const noexcept {
  end = std::min(end, _rows);
  const auto next = Next(row, end);
  return next == end ? next : next - (next - row) % STANDARD_VECTOR_SIZE;
}

uint64_t EmptyRows::CountPieces(uint64_t first, uint64_t last) const noexcept {
  uint64_t pieces = 0;
  VisitWords(first, last, [&](uint64_t word, uint64_t bits) {
    pieces += std::popcount(Word(word) & bits);
  });
  return pieces;
}

uint64_t EmptyRows::CountOthers(uint64_t begin, uint64_t end) const noexcept {
  SDB_ASSERT(end <= _rows);
  return end - begin -
         kPieceRows *
           CountPieces(math::DivCeil64(begin, kPieceRows), end / kPieceRows);
}

EmptyRows::Others EmptyRows::KeepOthers(uint64_t anchor, duckdb::idx_t span,
                                        duckdb::SelectionVector& sel,
                                        duckdb::idx_t count) const {
  const auto end = anchor + span;
  SDB_ASSERT(end <= _rows);
  constexpr uint64_t kPiecesWorthASelection = 8;
  const auto first_word = anchor / kPieceRows / 64;
  std::array<uint64_t, 2> live{};
  uint64_t empty = 0;
  VisitWords(anchor / kPieceRows, math::DivCeil64(end, kPieceRows),
             [&](uint64_t word, uint64_t bits) {
               const auto pieces = Word(word) & bits;
               live[word - first_word] = bits & ~pieces;
               empty += std::popcount(pieces);
             });
  if (empty < kPiecesWorthASelection) {
    return {.offered = span, .kept = count};
  }
  Others others;
  duckdb::idx_t i = 0;
  for (uint64_t word = 0; word != live.size(); ++word) {
    for (auto pieces = live[word]; pieces != 0; pieces &= pieces - 1) {
      const auto row =
        ((first_word + word) * 64 + std::countr_zero(pieces)) * kPieceRows;
      const auto first =
        static_cast<duckdb::idx_t>(std::max(row, anchor) - anchor);
      const auto last =
        static_cast<duckdb::idx_t>(std::min(row + kPieceRows, end) - anchor);
      others.offered += last - first;
      if (count == span) {
        for (auto kept = first; kept != last; ++kept) {
          sel.set_index(others.kept++, kept);
        }
        continue;
      }
      while (i < count && sel.get_index(i) < first) {
        ++i;
      }
      for (; i < count && sel.get_index(i) < last; ++i) {
        sel.set_index(others.kept++, sel.get_index(i));
      }
    }
  }
  return others;
}

WholePieces::WholePieces(uint64_t anchor, const duckdb::SelectionVector& given,
                         duckdb::idx_t count, uint64_t rows) noexcept
  : _word{anchor / kPieceRows / 64} {
  for (duckdb::idx_t i = 0; i < count;) {
    const auto row = anchor + given.get_index(i);
    const auto piece = row / kPieceRows;
    const auto end = std::min((piece + 1) * kPieceRows, rows);
    const auto next = i + (end - row);
    if (row % kPieceRows == 0 && next <= count &&
        anchor + given.get_index(next - 1) == end - 1) {
      _pieces[piece / 64 - _word] |= uint64_t{1} << (piece % 64);
      i = next;
      continue;
    }
    while (i < count && anchor + given.get_index(i) < end) {
      ++i;
    }
  }
}

bool EmptyRun::Open() {
  if (!_pieces && _memory && _memory->Remember(_filters, _rows, _pieces) &&
      !_pieces) {
    _memory = nullptr;
  }
  return static_cast<bool>(_pieces);
}

template<typename Without>
void EmptyRun::Mark(uint64_t end, Without without) {
  const auto first = math::DivCeil64(_begin, kPieceRows);
  VisitWords(first, end / kPieceRows, [&](uint64_t word, uint64_t bits) {
    bits = without(word, bits) & ~UpdatedPieces(_filters, word);
    if (bits == 0 || !Open()) {
      return;
    }
    AddPieces(_pieces.get(), _rows, word, bits);
  });
}

void EmptyRun::Mark(uint64_t end) {
  Mark(end, [](uint64_t, uint64_t bits) { return bits; });
  if (_pieces) {
    _begin = std::max(_begin, end / kPieceRows * kPieceRows);
  }
}

void EmptyRun::NoteWithin(const WholePieces& whole, uint64_t anchor,
                          duckdb::idx_t span,
                          const duckdb::SelectionVector& sel,
                          duckdb::idx_t passed) {
  if (!NotesPieces() || passed * kPieceRows >= span) {
    return;
  }
  _begin = anchor;
  _end = EndOf(anchor + span);
  MarkGaps(anchor, sel, passed, &whole);
  _begin = _end;
}

void EmptyRun::MarkGaps(uint64_t anchor, const duckdb::SelectionVector& sel,
                        duckdb::idx_t passed, const WholePieces* whole) {
  if (passed == 0 && !whole) {
    MarkUntil(_end);
    return;
  }
  SDB_ASSERT(_least == kPieceRows);
  duckdb::idx_t i = 0;
  Mark(_end, [&](uint64_t word, uint64_t bits) {
    if (whole) {
      bits &= whole->InWord(word);
    }
    for (; i < passed; ++i) {
      const auto piece = (anchor + sel.get_index(i)) / kPieceRows;
      if (piece / 64 > word) {
        break;
      }
      if (piece / 64 == word) {
        bits &= ~(uint64_t{1} << (piece % 64));
      }
    }
    return bits;
  });
  if (passed != 0) {
    _begin = anchor + sel.get_index(passed - 1) + 1;
  }
}

}  // namespace irs
