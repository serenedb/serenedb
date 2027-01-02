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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs {

class RankBitVector {
  static constexpr size_t kLineWords = 6;

 public:
  static constexpr size_t kLineBits = kLineWords * 64;

  RankBitVector() = default;

  explicit RankBitVector(size_t size, const TrackedAllocator<char>& memory = {})
    : _size{size}, _lines(LineCount(size), Line{}, memory) {}

  static RankBitVector ForOverwrite(size_t size,
                                    const TrackedAllocator<char>& memory) {
    const auto lines = LineCount(size);
    RankBitVector bits;
    bits._size = size;
    bits._lines = ScratchVector<Line>(lines, memory);
    bits._lines[lines - 1] = {};
    return bits;
  }

  size_t Size() const noexcept { return _size; }

  void SetWord(size_t w, uint64_t bits) noexcept {
    _lines[w / kLineWords].words[w % kLineWords] = bits;
  }

  void AddToWord(size_t w, uint64_t bits) noexcept {
    std::atomic_ref{_lines[w / kLineWords].words[w % kLineWords]}.fetch_or(
      bits, std::memory_order_relaxed);
  }

  void KeepInWord(size_t w, uint64_t bits) noexcept {
    _lines[w / kLineWords].words[w % kLineWords] &= bits;
  }

  void Finish() noexcept { FinishLines(0, _size + 1, 0); }

  void FinishLines(size_t begin, size_t end, uint64_t ones) noexcept {
    SDB_ASSERT(begin % kLineBits == 0);
    for (size_t l = begin / kLineBits, last = (end - 1) / kLineBits; l <= last;
         ++l) {
      auto& line = _lines[l];
      line.ones = ones;
      uint64_t prefix = 0;
      uint64_t in_line = 0;
      for (size_t w = 0; w != kLineWords; ++w) {
        prefix |= in_line << (kPrefixBits * w);
        in_line += std::popcount(line.words[w]);
      }
      line.prefix = prefix;
      ones += in_line;
    }
  }

  bool Contains(size_t i) const noexcept {
    SDB_ASSERT(i < _size);
    const auto bit = i % kLineBits;
    return (_lines[i / kLineBits].words[bit / 64] >> (bit % 64)) & 1;
  }

  size_t Rank1(size_t i) const noexcept {
    SDB_ASSERT(i <= _size);
    const auto& line = _lines[i / kLineBits];
    const auto bit = i % kLineBits;
    const auto w = bit / 64;
    const auto before = (line.prefix >> (kPrefixBits * w)) & kPrefixMask;
    const auto mask = (uint64_t{1} << (bit % 64)) - 1;
    return line.ones + before + std::popcount(line.words[w] & mask);
  }

 private:
  static constexpr size_t kPrefixBits = 9;
  static constexpr uint64_t kPrefixMask = (uint64_t{1} << kPrefixBits) - 1;

  struct ABSL_CACHELINE_ALIGNED Line {
    uint64_t ones;
    uint64_t prefix;
    uint64_t words[kLineWords];
  };

  static size_t LineCount(size_t size) noexcept { return size / kLineBits + 1; }

  size_t _size = 0;
  ScratchVector<Line> _lines;
};

class WaveletMatrix {
 public:
  struct Range {
    size_t begin = 0;
    size_t end = 0;
  };

  WaveletMatrix() = default;

  WaveletMatrix(size_t size, size_t levels,
                const TrackedAllocator<char>& memory = {})
    : _size{size}, _levels(levels), _zeros(levels) {
    for (auto& level : _levels) {
      level = RankBitVector::ForOverwrite(size, memory);
    }
  }

  size_t Size() const noexcept { return _size; }

  size_t Levels() const noexcept { return _levels.size(); }

  template<typename E>
  size_t CountZeros(size_t level, const E* values, size_t begin,
                    size_t end) const noexcept {
    const auto shift = _levels.size() - 1 - level;
    size_t zeros = 0;
    for (auto i = begin; i != end; ++i) {
      zeros += 1 - ((values[i] >> shift) & 1);
    }
    return zeros;
  }

  void SetZeros(size_t level, size_t zeros) noexcept { _zeros[level] = zeros; }

  template<typename E>
  void Partition(size_t level, const E* current, E* next, size_t begin,
                 size_t end, size_t zeros_before) noexcept {
    SDB_ASSERT(begin % RankBitVector::kLineBits == 0);
    const auto shift = _levels.size() - 1 - level;
    auto& bits = _levels[level];
    auto zero = zeros_before;
    auto one = _zeros[level] + begin - zeros_before;
    for (auto word_begin = begin; word_begin < end; word_begin += 64) {
      const auto word_end = std::min(end, word_begin + 64);
      uint64_t word = 0;
      for (auto i = word_begin; i != word_end; ++i) {
        const auto value = current[i];
        const uint64_t bit = (value >> shift) & 1;
        word |= bit << (i - word_begin);
        next[bit ? one : zero] = value;
        one += bit;
        zero += 1 - bit;
      }
      bits.SetWord(word_begin / 64, word);
    }
    bits.FinishLines(begin, end == _size ? end + 1 : end, begin - zeros_before);
  }

  template<size_t N>
  uint64_t Select(const std::array<Range, N>& ranges, size_t count,
                  uint64_t k) const noexcept {
    return Select(ranges, count, std::array{k})[0];
  }

  template<size_t N, size_t M>
  std::array<uint64_t, M> Select(const std::array<Range, N>& ranges,
                                 size_t count,
                                 std::array<uint64_t, M> ks) const noexcept {
    SDB_ASSERT(0 < count && count <= N);
    return Resolve<ByteAxis<N>>(static_cast<uint32_t>(count - 1),
                                [&]<uint32_t Last> IRS_FORCE_INLINE {
                                  return SelectIn<Last + 1>(ranges, ks);
                                });
  }

  size_t CountLess(Range range, uint64_t value) const noexcept {
    const auto levels = _levels.size();
    if (static_cast<size_t>(std::bit_width(value)) > levels) {
      return range.end - range.begin;
    }
    size_t less = 0;
    for (size_t level = 0; level != levels; ++level) {
      const auto& bits = _levels[level];
      const Range ones{bits.Rank1(range.begin), bits.Rank1(range.end)};
      const auto zeros = (range.end - range.begin) - (ones.end - ones.begin);
      const bool right = (value >> (levels - 1 - level)) & 1;
      less += right ? zeros : 0;
      range.begin =
        right ? _zeros[level] + ones.begin : range.begin - ones.begin;
      range.end = right ? _zeros[level] + ones.end : range.end - ones.end;
    }
    return less;
  }

 private:
  template<size_t C, size_t N, size_t M>
  std::array<uint64_t, M> SelectIn(const std::array<Range, N>& ranges,
                                   std::array<uint64_t, M> ks) const noexcept {
    std::array<std::array<Range, C>, M> paths;
    for (auto& path : paths) {
      absl::c_copy_n(ranges, C, path.begin());
    }
    std::array<uint64_t, M> values{};
    for (size_t level = 0; level != _levels.size(); ++level) {
      const auto& bits = _levels[level];
      const auto level_zeros = _zeros[level];
      for (size_t m = 0; m != M; ++m) {
        auto& path = paths[m];
        std::array<Range, C> ones;
        size_t zeros = 0;
        for (size_t r = 0; r != C; ++r) {
          ones[r] = {bits.Rank1(path[r].begin), bits.Rank1(path[r].end)};
          zeros +=
            (path[r].end - path[r].begin) - (ones[r].end - ones[r].begin);
        }
        const bool right = ks[m] >= zeros;
        values[m] = values[m] * 2 + right;
        ks[m] -= right ? zeros : 0;
        for (size_t r = 0; r != C; ++r) {
          path[r].begin =
            right ? level_zeros + ones[r].begin : path[r].begin - ones[r].begin;
          path[r].end =
            right ? level_zeros + ones[r].end : path[r].end - ones[r].end;
        }
      }
    }
    return values;
  }

  size_t _size = 0;
  std::vector<RankBitVector> _levels;
  std::vector<size_t> _zeros;
};

}  // namespace irs
