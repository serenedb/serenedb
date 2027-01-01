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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "iresearch/vector/selection.hpp"

namespace irs {

class ColumnPatch;

class LastingFilter {
 public:
  virtual ~LastingFilter() = default;

  virtual bool Equals(const LastingFilter& other) const = 0;
  virtual std::shared_ptr<const LastingFilter> Share() const = 0;
  virtual uint64_t Bytes() const = 0;

  const uint64_t hash;

 protected:
  explicit LastingFilter(uint64_t hash) noexcept : hash{hash} {}
};

struct FilterOnColumn {
  field_id field;
  const LastingFilter* filter;
  std::span<const std::string_view> path;
  const ColumnPatch* updates = nullptr;
};

class EmptyPlaces {
 public:
  static constexpr uint64_t kPieceRows = STANDARD_VECTOR_SIZE / 64;

  explicit EmptyPlaces(uint64_t rows);

  uint64_t Vectors(uint64_t word) const noexcept {
    return _vectors[word].load(std::memory_order_relaxed);
  }
  uint64_t Pieces(uint64_t vector) const noexcept {
    if (Vectors(vector / 64) >> (vector % 64) & 1) {
      return ~uint64_t{0};
    }
    const auto* pieces = _pieces[vector / 64].TryGet();
    return pieces ? pieces[vector % 64].load(std::memory_order_relaxed) : 0;
  }
  bool AddVectors(uint64_t word, uint64_t vectors) noexcept;
  bool AddPieces(uint64_t vector, uint64_t pieces);

  std::atomic<bool> any{false};
  std::atomic<bool> complete{false};

 private:
  using Word = std::atomic<uint64_t>;

  std::vector<Word> _vectors;
  std::vector<Lazy<std::unique_ptr<Word[]>>> _pieces;
};

enum class NotesFor : uint8_t {
  Nothing,
  AllFilters,
  EachFilter,
};

template<size_t Size>
class RecentHashes {
 public:
  bool Holds(uint64_t hash) const noexcept {
    return absl::c_any_of(_hashes, [&](const std::atomic<uint64_t>& recent) {
      return recent.load(std::memory_order_relaxed) == hash;
    });
  }
  void Add(uint64_t hash) noexcept {
    const auto next = _next.fetch_add(1, std::memory_order_relaxed);
    _hashes[next % Size].store(hash, std::memory_order_relaxed);
  }

 private:
  std::array<std::atomic<uint64_t>, Size> _hashes{};
  std::atomic<uint32_t> _next{0};
};

class FilterMemory {
 public:
  static constexpr uint64_t kMostFilterBytes = 64 << 10;

  using Places = std::shared_ptr<EmptyPlaces>;

  struct Recalled {
    containers::SmallVector<Places, 4> known;
    EmptyPlaces* all_filters = nullptr;
    containers::SmallVector<Places, 4> notes;
  };

  static bool Fits(uint64_t rows) noexcept {
    return Bytes(1, rows) <= rows / 8;
  }

  static uint64_t Bit(const LastingFilter& filter) noexcept {
    return uint64_t{1} << (filter.hash % 64);
  }

  bool CameBefore(uint64_t filters_hash) noexcept;
  bool FindsNothing(uint64_t filters_hash) const noexcept {
    return _nothing.Holds(filters_hash);
  }
  void FoundNothing(uint64_t filters_hash) noexcept {
    _nothing.Add(filters_hash);
  }
  bool MayKnow(uint64_t filter_bits) const noexcept {
    return (_first_filters.load(std::memory_order_relaxed) & filter_bits) != 0;
  }
  Recalled Recall(std::span<const FilterOnColumn> filters, uint64_t rows,
                  NotesFor notes_for);
  void Keep(std::span<const FilterOnColumn> filters, const Places& places,
            uint64_t rows);

 private:
  struct Filter {
    field_id field;
    std::shared_ptr<const LastingFilter> filter;
    std::vector<std::string> path;
  };

  struct Entry {
    bool FollowsFrom(std::span<const FilterOnColumn> others) const;
    bool HasAll(std::span<const FilterOnColumn> others) const;

    std::vector<Filter> filters;
    Places places;
    uint64_t bytes = 0;
    int64_t last_used = 0;
  };

  static uint64_t Bytes(size_t filters, uint64_t rows) noexcept;
  static bool Fits(std::span<const FilterOnColumn> filters, uint64_t rows);

  std::atomic<uint64_t> _first_filters{0};
  RecentHashes<16> _nothing;
  RecentHashes<64> _came;
  absl::Mutex _mutex;
  std::vector<Entry> _entries ABSL_GUARDED_BY(_mutex);
  uint64_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
};

class EmptyNotes {
 public:
  EmptyNotes(FilterMemory& memory, std::span<const FilterOnColumn> filters,
             const FilterMemory::Places& places, uint64_t rows) noexcept;

  explicit operator bool() const noexcept { return _places != nullptr; }
  void NotePieces() noexcept { _notes_pieces = true; }
  uint64_t FindWhole(uint64_t anchor, duckdb::idx_t span,
                     const duckdb::SelectionVector& given,
                     duckdb::idx_t count) const noexcept {
    return count == span              ? ~uint64_t{0}
           : _places && _notes_pieces ? WholePieces(anchor, span, given, count)
                                      : 0;
  }
  void NoMatch(uint64_t anchor, duckdb::idx_t span) {
    if (anchor != _end) {
      Write();
      _begin = anchor;
    }
    _end = anchor + span;
  }
  void Note(uint64_t anchor, duckdb::idx_t span, uint64_t whole,
            const duckdb::SelectionVector& sel, duckdb::idx_t passed) {
    if (passed == 0 && whole == ~uint64_t{0}) {
      NoMatch(anchor, span);
    } else if (_notes_pieces && whole != 0 &&
               passed * EmptyPlaces::kPieceRows < span) {
      if (IsVector(anchor, span)) {
        NoteVector(anchor / STANDARD_VECTOR_SIZE, whole, sel, passed);
      } else {
        NoteBetween(anchor, span, sel, passed);
      }
    }
  }
  bool Finish() {
    Write();
    return std::exchange(_learned, false);
  }

 private:
  void Write();
  bool IsVector(uint64_t anchor, duckdb::idx_t span) const noexcept {
    return anchor % STANDARD_VECTOR_SIZE == 0 &&
           (span == STANDARD_VECTOR_SIZE || anchor + span == _rows);
  }
  uint64_t WholePieces(uint64_t anchor, duckdb::idx_t span,
                       const duckdb::SelectionVector& given,
                       duckdb::idx_t count) const noexcept;
  EmptyPlaces& Open();
  void NoteVector(uint64_t vector, uint64_t whole,
                  const duckdb::SelectionVector& sel, duckdb::idx_t passed);
  void NoteBetween(uint64_t anchor, duckdb::idx_t span,
                   const duckdb::SelectionVector& sel, duckdb::idx_t passed);
  void WritePieces(uint64_t begin, uint64_t end);
  void AddPieces(uint64_t vector, uint64_t pieces);

  FilterMemory* _memory;
  std::span<const FilterOnColumn> _filters;
  const FilterMemory::Places* _places;
  uint64_t _rows;
  uint64_t _begin = 0;
  uint64_t _end = 0;
  bool _notes_pieces = false;
  bool _updated = false;
  bool _learned = false;
};

class EmptyRows {
 public:
  struct Others {
    duckdb::idx_t left_out = 0;
    duckdb::idx_t kept = 0;
  };

  EmptyRows(FilterMemory& memory, std::vector<FilterOnColumn> filters,
            uint64_t filters_hash, uint64_t rows, NotesFor notes_for);

  void Complete() const;

  uint64_t Rows() const noexcept { return _rows; }
  bool Any() const noexcept { return !_recalled.known.empty(); }
  size_t CountNotes() const noexcept { return _recalled.notes.size(); }
  EmptyNotes Notes(size_t at) const noexcept;

  bool Hold(uint64_t begin, uint64_t end) const noexcept;
  uint64_t LiveUntil(uint64_t row) const noexcept;
  uint64_t SkipVectors(uint64_t row, uint64_t end) const noexcept;
  Others CountOthers(uint64_t begin, uint64_t end) const noexcept;
  duckdb::idx_t KeepOthers(uint64_t anchor, duckdb::idx_t span,
                           duckdb::SelectionVector& sel,
                           duckdb::idx_t count) const;

 private:
  uint64_t Vectors(uint64_t word) const noexcept;
  uint64_t Pieces(uint64_t vector) const noexcept;
  uint64_t NextVector(uint64_t vector, uint64_t end) const noexcept;

  FilterMemory& _memory;
  const std::vector<FilterOnColumn> _filters;
  const uint64_t _filters_hash;
  const uint64_t _rows;
  const FilterMemory::Recalled _recalled;
};

using EmptyRowsPtr = std::shared_ptr<const EmptyRows>;

}  // namespace irs
