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

#include "iresearch/formats/column/codecs/codec.hpp"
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
  bool has_nulls = false;
};

struct ListedBlock {
  size_t block = 0;
  std::unique_ptr<codecs::ColumnSegment> segment;
  std::unique_ptr<codecs::SegmentScanState> values;
};

struct DistinctState {
  ListedBlock listed;
  std::unique_ptr<ColumnChanges> changes;
};

class RunWindow {
  static constexpr uint32_t kBits = BitsRequired<uint64_t>();

 public:
  using PickedBits = std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits + 1>;

  void Open(uint64_t row, uint64_t end, uint64_t rows) noexcept {
    _row = row;
    _end = std::min(
      end, row + std::clamp<uint64_t>(rows, STANDARD_VECTOR_SIZE, kWindowRows));
    _next = end;
    _words = Words();
    std::fill_n(_ends.data(), _words, uint64_t{0});
    _from = _to = 0;
    _before[0] = 0;
  }

  uint64_t Row() const noexcept { return _row; }
  uint64_t End() const noexcept { return _end; }
  uint64_t Next() const noexcept { return _next; }
  uint32_t Rows() const noexcept { return static_cast<uint32_t>(_end - _row); }
  size_t Words() const noexcept { return math::DivCeil64(Rows(), kBits); }

  void StopAt(uint64_t row) noexcept { _next = std::min(_next, row); }

  void AddChanges(const uint64_t* changes) noexcept {
    const auto words = Words();
    for (size_t word = 0; word != words; ++word) {
      _ends[word] |= changes[word];
    }
  }

  void Close() noexcept {
    const auto last = Rows() - 1;
    const auto open_end = NextSetBit(_ends.data(), last, _words);
    if (open_end != _words * kBits) {
      StopAt(_row + open_end + 1);
    }
    _words = Words();
    auto& last_word = _ends[_words - 1];
    last_word &= TailMask(last + 1);
    SetBit(last_word, last % kBits);
    for (size_t word = 0; word != _words; ++word) {
      _before[word + 1] = _before[word] + std::popcount(_ends[word]);
    }
  }

  bool RunsPay() const noexcept {
    return 8 * _before[_words] <= 5 * Rows() + 8;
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

  PickedBits Pick(const uint64_t* bits) const noexcept {
    PickedBits picked;
    auto* next = picked.data();
    uint64_t open = 0;
    uint32_t filled = 0;
    for (auto word = _from; word != _to; ++word) {
      const auto found = CompressBits(bits[word], _ends[word]);
      open |= found << filled;
      *next = open;
      const auto rest = found >> 1 >> (kBits - 1 - filled);
      filled += std::popcount(_ends[word]);
      const bool is_full = filled >= kBits;
      open = is_full ? rest : open;
      next += is_full;
      filled %= kBits;
    }
    *next = open;
    return picked;
  }

 private:
  uint64_t _row = std::numeric_limits<uint64_t>::max();
  uint64_t _end = 0;
  uint64_t _next = 0;
  size_t _words = 0;
  size_t _from = 0;
  size_t _to = 0;
  WindowBits _ends;
  std::array<uint32_t, kWindowWords + 1> _before;
};

}  // namespace irs
