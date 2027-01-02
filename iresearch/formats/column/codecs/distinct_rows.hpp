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
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/run_window.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/encoding/expand_runs.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/size.hpp"

namespace irs::codecs {

template<typename T>
class MarkedRuns {
 public:
  template<typename Numbers>
  uint64_t Mark(Numbers& numbers, uint64_t first, uint32_t rows,
                uint64_t* changes) {
    if (!_values) {
      _values = std::make_unique_for_overwrite<T[]>(
        kWindowRows + encoding::kBlockRows + encoding::kRunsRoom);
    }
    std::fill_n(changes, math::DivCeil64(rows, kBits), uint64_t{0});
    _size = 0;
    _next = 0;
    ForEachPiece(first, rows, [&](const Piece& piece) {
      AddBlock(numbers, piece, changes);
    });
    const uint64_t end = first + rows;
    _same_until = end == numbers.Size() ? end : numbers.SameUntil(end - 1);
    return _same_until;
  }

  uint64_t Repeat(const uint64_t* changes, uint32_t count, T* out) noexcept {
    const auto* const values = _values.get() + _next;
    if constexpr (sizeof(T) <= sizeof(uint64_t)) {
      std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits + 1> starts;
      uint64_t carry = 0;
      for (size_t word = 0; word * kBits < count; ++word) {
        starts[word] = changes[word] << 1 | carry;
        carry = changes[word] >> (kBits - 1);
      }
      encoding::ExpandRuns(starts.data(), values, count, out);
    } else {
      size_t run = 0;
      for (uint32_t row = 0; row != count; ++row) {
        out[row] = values[run];
        run += changes[row / kBits] >> row % kBits & 1;
      }
    }
    const auto ended = CountBitRange(changes, 0, count);
    _next = std::min<size_t>(_next + ended, _size - 1);
    return ended == 0 && _next + 1 == _size ? _same_until : 0;
  }

 private:
  static constexpr uint32_t kBits = BitsRequired<uint64_t>();

  template<typename Numbers>
  void AddBlock(Numbers& numbers, const Piece& piece, uint64_t* changes) {
    std::array<uint64_t, encoding::kMaskWords + 1> starts;
    auto* const to = _values.get() + _size;
    numbers.Runs(piece.block, starts.data(), to);
    starts.back() = 0;
    const auto first = static_cast<uint32_t>(piece.at);
    const auto rows = static_cast<uint32_t>(piece.rows);
    const auto done = static_cast<uint32_t>(piece.done);
    const size_t run =
      first == 0 ? 0 : CountBitRange(starts.data(), 0, first + 1);
    const size_t more =
      rows == 1 ? 0 : CountBitRange(starts.data(), first + 1, first + rows);
    const bool goes_on =
      _size != 0 && std::memcmp(to - 1, to + run, sizeof(T)) == 0;
    if (_size != 0 && !goes_on) {
      SetBit(changes[(done - 1) / kBits], (done - 1) % kBits);
    }
    const size_t from = run + (goes_on ? 1 : 0);
    const size_t taken = more + (goes_on ? 0 : 1);
    if (from != 0) {
      std::copy_n(to + from, taken, to);
    }
    _size += taken;
    for (uint32_t row = 1; row < rows; row += kBits) {
      const auto at = first + row;
      const auto shift = at % kBits;
      const uint64_t bits =
        (starts[at / kBits] >> shift | starts[at / kBits + 1]
                                         << 1 << (kBits - 1 - shift)) &
        LowBits(rows - row);
      const auto end = done + row - 1;
      changes[end / kBits] |= bits << end % kBits;
      if (const auto high = bits >> 1 >> (kBits - 1 - end % kBits)) {
        changes[end / kBits + 1] |= high;
      }
    }
  }

  std::unique_ptr<T[]> _values;
  size_t _size = 0;
  size_t _next = 0;
  uint64_t _same_until = 0;
};

inline encoding::PartCursor CursorAtList(const ColumnSegment& segment,
                                         const PinnedPart& bytes) {
  auto in = bytes.Cursor();
  if (segment.lists_source) {
    in = in.Source();
  }
  in.Advance(segment.list.begin);
  return in;
}

template<typename T, typename Values>
class ListedValues final : public SegmentScanState {
 public:
  template<typename... Args>
  explicit ListedValues(const ColumnSegment& segment, const Args&... args)
    : _bytes{segment.PinPart()},
      _null{segment.stats.CanHaveNull()},
      _left{segment.list.size},
      _values{CursorAtList(segment, _bytes), segment, args...} {}

  DistinctScan Take(const ColumnSegment& segment, duckdb::idx_t most,
                    duckdb::Vector& result) {
    duckdb::idx_t count = 0;
    if (std::exchange(_null, false)) {
      duckdb::FlatVector::SetNull(result, count++, true);
    }
    const auto some = std::min<duckdb::idx_t>(most - count, _left);
    _values.Copy(segment.list.size - _left, some,
                 duckdb::FlatVector::GetDataMutableUnsafe<T>(result) + count);
    _left -= some;
    return {.values = count + some, .rows = _left == 0 ? segment.count : 0};
  }

 private:
  PinnedPart _bytes;
  bool _null;
  size_t _left;
  Values _values;
};

}  // namespace irs::codecs
