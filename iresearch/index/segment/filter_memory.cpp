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
#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <bit>
#include <mutex>
#include <utility>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"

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

bool FilterMemory::CameBefore(
  std::span<const FilterOnColumn> filters) noexcept {
  static std::array<std::atomic<uint64_t>, 4096> last;
  uint64_t hash = 0;
  for (const auto& filter : filters) {
    hash += absl::HashOf(filter.field, filter.filter->hash);
  }
  return last[hash % last.size()].exchange(hash, std::memory_order_relaxed) ==
         hash;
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

FilterMemory::Pieces FilterMemory::Recall(
  std::span<const FilterOnColumn> filters, uint64_t rows) {
  if (_empty.load(std::memory_order_relaxed)) {
    return nullptr;
  }
  const absl::MutexLock lock{&_mutex};
  const auto used = std::stable_partition(
    _entries.begin(), _entries.end(),
    [&](const Entry& entry) { return !entry.FollowsFrom(filters); });
  if (used == _entries.end()) {
    return nullptr;
  }
  const bool updated =
    absl::c_any_of(filters, [](const auto& filter) { return filter.updates; });
  if (std::next(used) == _entries.end() && !updated) {
    return used->pieces;
  }
  const auto words = math::DivCeil64(rows, 64 * kPieceRows);
  auto merged = std::make_shared<std::atomic<uint64_t>[]>(words);
  for (uint64_t word = 0; word != words; ++word) {
    uint64_t pieces = 0;
    for (auto entry = used; entry != _entries.end(); ++entry) {
      pieces |= entry->pieces[word].load(std::memory_order_relaxed);
    }
    if (updated) {
      pieces &= ~UpdatedPieces(filters, word);
    }
    merged[word].store(pieces, std::memory_order_relaxed);
  }
  return merged;
}

bool FilterMemory::Remember(std::span<const FilterOnColumn> filters,
                            uint64_t rows, Pieces& pieces) {
  const std::unique_lock lock{_mutex, std::try_to_lock};
  if (!lock) {
    return false;
  }
  const auto known = absl::c_find_if(_entries, [&](const Entry& entry) {
    return entry.filters.size() == filters.size() && entry.FollowsFrom(filters);
  });
  if (known != _entries.end()) {
    pieces = known->pieces;
    return true;
  }
  const auto words = math::DivCeil64(rows, 64 * kPieceRows);
  Entry entry{.first_hash = filters.front().filter->hash,
              .bytes = sizeof(Entry) + filters.size() * sizeof(Filter) +
                       words * sizeof(uint64_t)};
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
  auto kept = _entries.begin();
  for (; _bytes > limit; ++kept) {
    _bytes -= kept->bytes;
  }
  _entries.erase(_entries.begin(), kept);
  _entries.push_back(std::move(entry));
  _empty.store(false, std::memory_order_relaxed);
  return true;
}

void EmptyRows::Recall(FilterMemory& memory,
                       std::span<const FilterOnColumn> filters, uint64_t rows,
                       bool records) {
  _records = records ? &memory : nullptr;
  _pieces = memory.Recall(filters, rows);
  _rows = _pieces ? rows : 0;
}

uint64_t EmptyRows::Next(uint64_t row, uint64_t end) const noexcept {
  if (row >= end) {
    return row;
  }
  const auto piece = row / kPieceRows;
  const auto words = math::DivCeil64(end, 64 * kPieceRows);
  auto word = piece / 64;
  auto others = ~Word(word) & (~uint64_t{0} << (piece % 64));
  while (others == 0) {
    if (++word == words) {
      return end;
    }
    others = ~Word(word);
  }
  const auto next = word * 64 + std::countr_zero(others);
  return next == piece ? row : std::min(next * kPieceRows, end);
}

uint64_t EmptyRows::SkipVectors(uint64_t row) const noexcept {
  const auto next = Next(row, _rows);
  return next == _rows ? next : next - (next - row) % STANDARD_VECTOR_SIZE;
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
  if (CountPieces(anchor / kPieceRows, math::DivCeil64(end, kPieceRows)) <
      kPiecesWorthASelection) {
    return {.offered = span, .kept = count};
  }
  const duckdb::SelectionVector every_row;
  const auto& listed = count == span ? every_row : sel;
  Others others;
  duckdb::idx_t i = 0;
  for (auto row = Next(anchor, end); row < end; row = Next(row, end)) {
    const auto first = static_cast<duckdb::idx_t>(row - anchor);
    row = std::min(end, (row / kPieceRows + 1) * kPieceRows);
    const auto last = static_cast<duckdb::idx_t>(row - anchor);
    others.offered += last - first;
    while (i < count && listed.get_index(i) < first) {
      ++i;
    }
    for (; i < count && listed.get_index(i) < last; ++i) {
      sel.set_index(others.kept++, listed.get_index(i));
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
    auto& pieces = _pieces[word];
    if ((pieces.load(std::memory_order_relaxed) & bits) != bits) {
      pieces.fetch_or(bits, std::memory_order_relaxed);
    }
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
