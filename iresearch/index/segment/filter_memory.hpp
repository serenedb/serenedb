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

class FilterMemory {
 public:
  static constexpr uint64_t kPieceRows = STANDARD_VECTOR_SIZE / 64;
  static constexpr uint64_t kMostFilterBytes = 64 << 10;

  using Pieces = std::shared_ptr<std::atomic<uint64_t>[]>;

  struct Known {
    uint64_t Union(uint64_t word) const noexcept {
      uint64_t pieces = 0;
      for (const auto& entry : entries) {
        pieces |= entry[word].load(std::memory_order_relaxed);
      }
      return pieces;
    }

    containers::SmallVector<Pieces, 4> entries;
    std::atomic<uint64_t>* all_filters = nullptr;
  };

  static bool CameBefore(uint64_t filters_hash) noexcept;

  bool Empty() const noexcept { return _empty.load(std::memory_order_relaxed); }
  Known Recall(std::span<const FilterOnColumn> filters, uint64_t rows);
  bool Remember(std::span<const FilterOnColumn> filters, uint64_t rows,
                Pieces& pieces) ABSL_NO_THREAD_SAFETY_ANALYSIS;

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
    Pieces pieces;
    uint64_t bytes = 0;
    int64_t last_used = 0;
  };

  std::atomic<bool> _empty{true};
  absl::Mutex _mutex;
  std::vector<Entry> _entries ABSL_GUARDED_BY(_mutex);
  uint64_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
};

class EmptyRows {
 public:
  struct Others {
    duckdb::idx_t offered = 0;
    duckdb::idx_t kept = 0;
  };

  void Recall(FilterMemory& memory, std::span<const FilterOnColumn> filters,
              uint64_t rows, bool records);

  FilterMemory* Records() const noexcept { return _records; }
  bool Any() const noexcept { return _rows != 0; }
  bool Hold(uint64_t begin, uint64_t end) const noexcept {
    return end <= _rows && Next(begin, end) == end;
  }

  uint64_t SkipVectors(uint64_t row, uint64_t end) const noexcept;
  uint64_t CountOthers(uint64_t begin, uint64_t end) const noexcept;
  Others KeepOthers(uint64_t anchor, duckdb::idx_t span,
                    duckdb::SelectionVector& sel, duckdb::idx_t count) const;

 private:
  uint64_t Word(uint64_t vector) const noexcept;
  uint64_t NextVector(uint64_t vector, uint64_t end) const noexcept;
  uint64_t Next(uint64_t row, uint64_t end) const noexcept;
  uint64_t CountPieces(uint64_t first, uint64_t last) const noexcept;

  FilterMemory* _records = nullptr;
  uint64_t _rows = 0;
  FilterMemory::Known _known;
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

class EmptyRun {
 public:
  EmptyRun() = default;
  EmptyRun(FilterMemory& memory, std::span<const FilterOnColumn> filters,
           uint64_t rows) noexcept
    : _memory{&memory}, _filters{filters}, _rows{rows} {}

  bool Records() const noexcept { return _memory != nullptr; }
  void NotePieces() noexcept { _least = FilterMemory::kPieceRows; }
  bool NotesPieces() const noexcept {
    return _memory && _least == FilterMemory::kPieceRows;
  }
  WholePieces FindWhole(uint64_t anchor, const duckdb::SelectionVector& given,
                        duckdb::idx_t count) const noexcept {
    return {anchor, given, count, _rows};
  }

  IRS_FORCE_INLINE void Note(uint64_t anchor, duckdb::idx_t span,
                             const duckdb::SelectionVector& sel,
                             duckdb::idx_t passed) {
    if (!_memory) {
      return;
    }
    if (_end != anchor) {
      _begin = anchor;
    }
    _end = EndOf(anchor + span);
    if (passed == span) {
      _begin = _end;
      return;
    }
    if (passed * _least < span) {
      MarkGaps(anchor, sel, passed, nullptr);
      return;
    }
    MarkUntil(anchor + sel.get_index(0));
    _begin = anchor + sel.get_index(passed - 1) + 1;
    MarkUntil(_end);
  }
  void NoteWithin(const WholePieces& whole, uint64_t anchor, duckdb::idx_t span,
                  const duckdb::SelectionVector& sel, duckdb::idx_t passed);

 private:
  void MarkGaps(uint64_t anchor, const duckdb::SelectionVector& sel,
                duckdb::idx_t passed, const WholePieces* whole);
  bool Open();
  template<typename Without>
  void Mark(uint64_t end, Without without);
  void Mark(uint64_t end);
  void MarkUntil(uint64_t end) {
    if (end - _begin >= _least) {
      Mark(end);
    }
  }
  uint64_t EndOf(uint64_t row) const noexcept {
    return row == _rows
             ? math::DivCeil64(row, STANDARD_VECTOR_SIZE) * STANDARD_VECTOR_SIZE
             : row;
  }

  FilterMemory* _memory = nullptr;
  std::span<const FilterOnColumn> _filters;
  uint64_t _rows = 0;
  uint64_t _least = STANDARD_VECTOR_SIZE;
  uint64_t _begin = 0;
  uint64_t _end = 0;
  FilterMemory::Pieces _pieces;
};

}  // namespace irs
