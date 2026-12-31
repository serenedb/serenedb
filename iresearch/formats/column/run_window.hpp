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

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/vector/size.hpp"

namespace irs {

inline constexpr uint32_t kWindowRows = 8 * STANDARD_VECTOR_SIZE;
inline constexpr size_t kWindowWords = kWindowRows / BitsRequired<uint64_t>();
using WindowBits = std::array<uint64_t, kWindowWords>;

struct ColumnChanges {
  WindowBits values;
  std::array<uint64_t, kWindowWords + 1> valid;
  uint64_t valid_begin = 0;
  uint64_t valid_end = 0;
  bool has_nulls = false;
};

struct DistinctState {
  ColumnChanges& Changes() {
    if (!changes) {
      changes = std::make_unique<ColumnChanges>();
    }
    return *changes;
  }

  codecs::CodesPlace* unread_codes = nullptr;
  uint64_t listed_until = 0;
  std::unique_ptr<ColumnChanges> changes;
};

struct RunWork {
  static constexpr uint64_t kChangeCost = 18;
  static constexpr uint64_t kKeptRowCost = 38;
  static constexpr uint64_t kPlainRowCost = 5;
  static constexpr uint64_t kPlainLiveRowCost = 160;
  static constexpr uint64_t kPlainLiveCostPerRow = 30;
  static constexpr uint64_t kHeadStart = 56;

  bool Pays() const noexcept {
    const auto windows = kChangeCost * changes + kKeptRowCost * kept;
    const auto plain =
      kPlainRowCost * rows +
      std::min(kPlainLiveRowCost * live, kPlainLiveCostPerRow * rows);
    return windows <= plain + kHeadStart;
  }

  uint64_t rows = 0;
  uint64_t live = 0;
  uint64_t changes = 0;
  uint64_t kept = 0;
};

class RunWindow {
  static constexpr uint32_t kBits = BitsRequired<uint64_t>();
  static constexpr uint32_t kListedRows = 4;
  static constexpr uint32_t kListPad = 8;

 public:
  using PickedBits = std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits + 1>;

  void Open(uint64_t row, uint64_t end, uint64_t rows) noexcept {
    _row = row;
    _begin = row - row % kBits;
    _end = std::min(end, _begin + std::clamp<uint64_t>(
                                    rows, STANDARD_VECTOR_SIZE, kWindowRows));
    _next = end;
    _filled = 0;
    _words = _from = _to = 0;
    _before[0] = 0;
  }

  uint64_t Begin() const noexcept { return _begin; }
  uint64_t Row() const noexcept { return _row; }
  uint64_t End() const noexcept { return _end; }
  uint64_t Next() const noexcept { return _next; }
  size_t Words() const noexcept {
    return math::DivCeil64(_end - _begin, kBits);
  }

  void CutAt(uint64_t row) noexcept { _end = std::min(_end, row); }
  void StopAt(uint64_t row) noexcept { _next = std::min(_next, row); }

  void AddChanges(const uint64_t* changes) noexcept {
    const auto words = Words();
    if (_filled == 0) {
      _filled = words;
      std::copy_n(changes, words, _ends.data());
      return;
    }
    for (size_t word = 0; word != words; ++word) {
      _ends[word] |= changes[word];
    }
  }

  void Keep(const uint64_t* live, RunWork& work) noexcept {
    const auto last = static_cast<uint32_t>(_end - _begin) - 1;
    if (_filled == 0) {
      _filled = Words();
      std::fill_n(_ends.data(), _filled, uint64_t{0});
    }
    const auto open_end = NextSetBit(_ends.data(), last, _filled);
    if (open_end != _filled * kBits) {
      StopAt(_begin + open_end + 1);
    }
    _words = Words();
    auto& last_word = _ends[_words - 1];
    last_word &= TailMask(last + 1);
    SetBit(last_word, last % kBits);
    _ends[0] &= HeadMask(_row - _begin);
    _leaves_out = false;
    if (live) {
      work.changes += CountBits(_ends.data(), _words);
      work.live += Narrow(live);
    }
    for (size_t word = 0; word != _words; ++word) {
      _before[word + 1] = _before[word] + std::popcount(_ends[word]);
    }
    const auto kept = _before[_words];
    if (live) {
      work.kept += kept;
    } else {
      const auto rows = _end - _row;
      work = {.rows = rows, .live = rows, .changes = kept, .kept = kept};
    }
    if ((last_word >> last % kBits & 1) == 0) {
      _next = _end;
    }
  }

  bool Take(uint32_t room) noexcept {
    _from = _to;
    const auto* before = _before.data();
    _to = std::upper_bound(before + _from + 1, before + _words + 1,
                           before[_from] + room) -
          before - 1;
    if (Count() == 0) {
      _to = _from;
      return false;
    }
    ListRows();
    return true;
  }

  uint32_t Count() const noexcept { return _before[_to] - _before[_from]; }
  bool IsGiven() const noexcept { return _before[_to] == _before[_words]; }

  codecs::PickedRows Rows() const noexcept {
    return {
      .mask = {_ends.data() + _from, _to - _from},
      .count = Count(),
      .listed = {_rows.data(), _listed},
    };
  }

  const uint64_t* Taken(const WindowBits& bits) const noexcept {
    return bits.data() + _from;
  }

  PickedBits Pick(const uint64_t* bits) const noexcept {
    PickedBits picked;
    BitAppender rows{picked.data()};
    for (auto word = _from; word != _to; ++word) {
      rows.Append(CompressBits(bits[word], _ends[word]),
                  std::popcount(_ends[word]));
    }
    rows.Finish();
    return picked;
  }

 private:
  void ListRows() noexcept {
    const auto rows_per_word = _leaves_out ? kListedRows : 1;
    _listed = Count() < rows_per_word * (_to - _from) ? Count() : 0;
    if (_listed == 0) {
      return;
    }
    auto* rows = _rows.data();
    for (auto word = _from; word < _to; word += kBits) {
      rows = MaterializeWords(
        static_cast<duckdb::sel_t>((word - _from) * kBits), _ends.data() + word,
        std::min<size_t>(_to - word, kBits), rows);
    }
  }

  uint64_t Narrow(const uint64_t* live) noexcept {
    uint64_t live_rows = 0;
    uint64_t left_out = 0;
    auto asked = HeadMask(_row - _begin);
    unsigned long long carry = 0;
    for (size_t word = 0; word != _words; ++word) {
      const auto inside = ~_ends[word];
      const auto rows = live[word] & std::exchange(asked, ~uint64_t{0});
      const auto reached =
        __builtin_addcll(rows & inside, inside, carry, &carry);
      left_out |= _ends[word] & ~(rows | reached);
      _ends[word] &= rows | reached;
      live_rows += std::popcount(rows);
    }
    _leaves_out = left_out != 0;
    return live_rows;
  }

  uint64_t _begin = 0;
  uint64_t _row = std::numeric_limits<uint64_t>::max();
  uint64_t _end = 0;
  uint64_t _next = 0;
  size_t _filled = 0;
  size_t _words = 0;
  size_t _from = 0;
  size_t _to = 0;
  bool _leaves_out = false;
  uint32_t _listed = 0;
  WindowBits _ends;
  std::array<uint32_t, kWindowWords + 1> _before;
  std::array<duckdb::sel_t, STANDARD_VECTOR_SIZE + kListPad> _rows;
};

}  // namespace irs
