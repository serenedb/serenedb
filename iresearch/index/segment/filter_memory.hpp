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

#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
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
  EmptyPlaces(const EmptyPlaces&) = delete;
  EmptyPlaces& operator=(const EmptyPlaces&) = delete;
  ~EmptyPlaces();

  uint64_t Vectors(uint64_t word) const noexcept {
    return _vectors[word].load(std::memory_order_relaxed);
  }
  uint64_t Pieces(uint64_t vector) const noexcept;
  void AddVectors(uint64_t word, uint64_t vectors) noexcept;
  void AddPieces(uint64_t vector, uint64_t pieces);

  std::atomic<bool> kept{false};

 private:
  using Word = std::atomic<uint64_t>;

  Word* PiecesOf(uint64_t word);

  std::vector<Word> _vectors;
  std::vector<std::atomic<Word*>> _pieces;
};

enum class NotesFor : uint8_t {
  Nothing,
  AllFilters,
  EachFilter,
};

class FilterMemory {
 public:
  static constexpr uint64_t kMostFilterBytes = 64 << 10;

  using Places = std::shared_ptr<EmptyPlaces>;

  struct Known {
    Places places;
    uint64_t filters = 0;
  };

  struct Recalled {
    containers::SmallVector<Known, 4> known;
    EmptyPlaces* all_filters = nullptr;
    containers::SmallVector<Places, 4> notes;
  };

  static bool CameBefore(uint64_t filters_hash) noexcept;
  static bool Fits(uint64_t rows) noexcept {
    return Bytes(1, rows) <= rows / 8;
  }

  bool Empty() const noexcept { return _empty.load(std::memory_order_relaxed); }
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

    uint64_t first_hash = 0;
    std::vector<Filter> filters;
    Places places;
    uint64_t bytes = 0;
    int64_t last_used = 0;
  };

  static uint64_t Bytes(size_t filters, uint64_t rows) noexcept;
  static bool Fits(std::span<const FilterOnColumn> filters, uint64_t rows);

  std::atomic<bool> _empty{true};
  absl::Mutex _mutex;
  std::vector<Entry> _entries ABSL_GUARDED_BY(_mutex);
  uint64_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
};

class WholePieces {
 public:
  WholePieces(uint64_t anchor, const duckdb::SelectionVector& given,
              duckdb::idx_t count, uint64_t rows) noexcept;

  uint64_t InWord(uint64_t word) const noexcept {
    return word - _word < _pieces.size() ? _pieces[word - _word] : 0;
  }

 private:
  uint64_t _word;
  std::array<uint64_t, 2> _pieces{};
};

class EmptyNotes {
 public:
  EmptyNotes() = default;
  EmptyNotes(FilterMemory& memory, std::span<const FilterOnColumn> filters,
             const FilterMemory::Places& places, uint64_t rows) noexcept;

  explicit operator bool() const noexcept { return _places != nullptr; }
  void NotePieces() noexcept { _notes_pieces = true; }
  bool NotesPieces() const noexcept { return _notes_pieces; }
  WholePieces FindWhole(uint64_t anchor, const duckdb::SelectionVector& given,
                        duckdb::idx_t count) const noexcept {
    return {anchor, given, count, _rows};
  }

  void NoMatch(uint64_t anchor, duckdb::idx_t span) {
    if (anchor != _end) {
      Write();
      _begin = anchor;
    }
    _end = anchor + span;
  }
  void Match(uint64_t anchor) {
    if (anchor == _end) {
      Write();
    }
  }
  void Note(uint64_t anchor, duckdb::idx_t span,
            const duckdb::SelectionVector& sel, duckdb::idx_t passed,
            const std::optional<WholePieces>& whole);
  void Write();

 private:
  EmptyPlaces& Open();
  void WritePieces(uint64_t begin, uint64_t end);
  void AddPieces(uint64_t vector, uint64_t pieces);

  FilterMemory* _memory = nullptr;
  std::span<const FilterOnColumn> _filters;
  const FilterMemory::Places* _places = nullptr;
  uint64_t _rows = 0;
  uint64_t _begin = 0;
  uint64_t _end = 0;
  bool _notes_pieces = false;
  bool _updated = false;
};

class EmptyRows {
 public:
  struct Others {
    duckdb::idx_t left_out = 0;
    duckdb::idx_t kept = 0;
  };

  void Recall(FilterMemory& memory, std::span<const FilterOnColumn> filters,
              uint64_t rows, NotesFor notes_for);

  bool Any() const noexcept { return !_recalled.known.empty(); }
  uint64_t KnownFor(size_t filter) const noexcept;
  size_t CountNotes() const noexcept { return _recalled.notes.size(); }
  EmptyNotes Notes(std::span<const FilterOnColumn> filters,
                   size_t at) const noexcept;

  bool Hold(uint64_t begin, uint64_t end) const noexcept;
  uint64_t LiveUntil(uint64_t row) const noexcept;
  uint64_t SkipVectors(uint64_t row, uint64_t end) const noexcept;
  uint64_t CountOthers(uint64_t begin, uint64_t end,
                       uint64_t filters) const noexcept;
  Others KeepOthers(uint64_t anchor, duckdb::idx_t span,
                    duckdb::SelectionVector& sel, duckdb::idx_t count,
                    uint64_t filters) const;

 private:
  uint64_t Vectors(uint64_t word) const noexcept;
  uint64_t Pieces(uint64_t vector,
                  uint64_t filters = ~uint64_t{0}) const noexcept;
  uint64_t NextVector(uint64_t vector, uint64_t end) const noexcept;
  uint64_t Next(uint64_t row, uint64_t end) const noexcept;

  FilterMemory* _memory = nullptr;
  uint64_t _rows = 0;
  FilterMemory::Recalled _recalled;
};

}  // namespace irs
