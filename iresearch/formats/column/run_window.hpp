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

struct ColumnRuns : codecs::FrameRuns {
  uint64_t row = 0;
  uint32_t run = 0;
  uint32_t next_run = 0;
  bool has_nulls = false;
  WindowBits ended;
  std::array<uint64_t, kWindowWords + 1> valid;
};

struct DistinctState {
  codecs::CodesPlace* unread_codes = nullptr;
  std::unique_ptr<ColumnRuns> runs;
};

class RunWindow {
  static constexpr uint32_t kBits = BitsRequired<uint64_t>();

 public:
  struct Picked {
    bool operator[](uint32_t row) const noexcept {
      return words[row / kBits] >> row % kBits & 1;
    }

    void Put(uint32_t word, uint64_t bits) noexcept {
      words[word] = bits;
      count += std::popcount(bits);
    }

    std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits + 1> words{};
    uint32_t count = 0;
  };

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

  void CutAt(uint64_t row) noexcept { _end = std::min(_end, row); }
  void StopAt(uint64_t row) noexcept { _next = std::min(_next, row); }

  void AddEnds(const uint64_t* ends) noexcept {
    const auto words = Words();
    if (_filled == 0) {
      _filled = words;
      std::copy_n(ends, words, _ends.data());
      return;
    }
    for (size_t word = 0; word != words; ++word) {
      _ends[word] |= ends[word];
    }
  }

  bool RunsPay() const noexcept {
    const auto runs =
      KeepsEachRun() ? _before[_words] : CountBits(_ends.data(), _words);
    return 8 * runs <= 5 * (_end - _row) + 8;
  }

  void KeepNone(uint64_t next) noexcept {
    CutAt(next);
    _next = std::max(_end, std::min(_next, next));
  }

  void Keep(const uint64_t* live = nullptr) noexcept {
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
    auto asked = HeadMask(_row - _begin);
    _ends[0] &= asked;
    unsigned long long carry = 0;
    uint64_t dropped = 0;
    for (size_t word = 0; word != _words; ++word) {
      auto kept = _ends[word];
      if (live) {
        const auto rows = live[word] & std::exchange(asked, ~uint64_t{0});
        const auto reached =
          __builtin_addcll(rows & ~kept, ~kept, carry, &carry);
        kept &= rows | reached;
        dropped |= kept ^ _ends[word];
        _live_ends[word] = kept;
      }
      _before[word + 1] = _before[word] + std::popcount(kept);
    }
    _kept = dropped != 0 ? _live_ends.data() : _ends.data();
    if ((_kept[_words - 1] >> last % kBits & 1) == 0) {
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
    return true;
  }

  uint32_t Count() const noexcept { return _before[_to] - _before[_from]; }
  bool IsGiven() const noexcept { return _before[_to] == _before[_words]; }
  bool KeepsEachRun() const noexcept { return _kept == _ends.data(); }

  Picked Pick(const uint64_t* bits) const noexcept {
    Picked picked;
    uint64_t packed = 0;
    uint32_t at = 0;
    for (auto word = _from; word != _to; ++word) {
      const auto kept = _kept[word];
      if (kept == 0) {
        continue;
      }
      const auto found = CompressBits(bits[word], kept);
      const auto shift = at % kBits;
      const auto next = at + static_cast<uint32_t>(std::popcount(kept));
      packed |= found << shift;
      if (next / kBits != at / kBits) {
        picked.Put(at / kBits, packed);
        packed = found >> 1 >> (kBits - 1 - shift);
      }
      at = next;
    }
    picked.Put(at / kBits, packed);
    return picked;
  }

  void PickWords(const uint64_t* ended,
                 codecs::PickedRuns& picked) const noexcept {
    picked.ended = ended + _from;
    picked.ends = {_ends.data() + _from, _to - _from};
    picked.kept = _kept + _from;
  }

  uint32_t EndsBefore(const uint64_t* ended) const noexcept {
    uint32_t count = 0;
    for (size_t word = 0; word != _from; ++word) {
      count += std::popcount(ended[word] & _ends[word]);
    }
    return count;
  }

 private:
  size_t Words() const noexcept {
    return math::DivCeil64(_end - _begin, kBits);
  }

  uint64_t _begin = 0;
  uint64_t _row = std::numeric_limits<uint64_t>::max();
  uint64_t _end = 0;
  uint64_t _next = 0;
  size_t _filled = 0;
  size_t _words = 0;
  size_t _from = 0;
  size_t _to = 0;
  const uint64_t* _kept = nullptr;
  WindowBits _ends;
  WindowBits _live_ends;
  std::array<uint32_t, kWindowWords + 1> _before;
};

}  // namespace irs
