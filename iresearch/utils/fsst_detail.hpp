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
#include <absl/base/internal/endian.h>
#include <absl/hash/hash.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/fsst.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::fsst::detail {

inline constexpr uint32_t kMaxLength = 8;
inline constexpr uint64_t kVersion = 20190218;
inline constexpr uint64_t kCorruptSymbol = 32774747032022883ULL;

template<uint32_t kCodes>
class Counters {
 public:
  static constexpr uint32_t kSink = kCodes;

  struct Count1 {
    uint8_t high[kCodes + 1];
    uint8_t low[kCodes + 1];
  };

  void Save1(Count1& to) const noexcept { to = _count1; }

  void Restore1(const Count1& from) noexcept { _count1 = from; }

  void Count1Set(uint32_t pos, uint16_t value) noexcept {
    _count1.low[pos] = static_cast<uint8_t>(value & 255);
    _count1.high[pos] = static_cast<uint8_t>(value >> 8);
  }

  void Count1Inc(uint32_t pos) noexcept {
    if (!_count1.low[pos]++) {
      ++_count1.high[pos];
    }
  }

  void Count2Inc(uint32_t pos1, uint32_t pos2) noexcept {
    if (!_count2_low[pos1][pos2]++) {
      _count2_high[pos1][pos2 >> 1] += 1 << ((pos2 & 1) << 2);
      _pairs[pos1][pos2 >> 6] |= uint64_t{1} << (pos2 & 63);
      _rows[pos1 >> 6] |= uint64_t{1} << (pos1 & 63);
    }
  }

  uint32_t Count1Next(uint32_t& pos) const noexcept {
    uint64_t high = absl::little_endian::Load64(&_count1.high[pos]);
    const uint32_t zero = high ? (std::countr_zero(high) >> 3) : 7;
    high = (high >> (zero << 3)) & 255;
    if ((pos += zero) >= kCodes || !high) {
      return 0;
    }
    const uint32_t low = _count1.low[pos];
    if (low) {
      --high;
    }
    return static_cast<uint32_t>((high << 8) + low);
  }

  template<typename Visitor>
  void ForEachCount2(uint32_t pos1, Visitor&& visitor) const {
    for (uint32_t word = 0; word < kWords; ++word) {
      for (uint64_t bits = _pairs[pos1][word]; bits; bits &= bits - 1) {
        const uint32_t pos2 = word * 64 + std::countr_zero(bits);
        const uint32_t low = _count2_low[pos1][pos2];
        const uint32_t high =
          ((_count2_high[pos1][pos2 >> 1] >> ((pos2 & 1) << 2)) & 15) -
          (low != 0);
        visitor(pos2, (high << 8) + low);
      }
    }
  }

  void Clear1() noexcept { std::memset(&_count1, 0, sizeof(_count1)); }

  void Clear2() noexcept {
    for (uint32_t row = 0; row < kWords; ++row) {
      for (uint64_t rows = std::exchange(_rows[row], 0); rows;
           rows &= rows - 1) {
        const uint32_t pos1 = row * 64 + std::countr_zero(rows);
        for (uint32_t word = 0; word < kWords; ++word) {
          for (uint64_t bits = std::exchange(_pairs[pos1][word], 0); bits;
               bits &= bits - 1) {
            const uint32_t pos2 = word * 64 + std::countr_zero(bits);
            _count2_low[pos1][pos2] = 0;
            _count2_high[pos1][pos2 >> 1] = 0;
          }
        }
      }
    }
  }

 private:
  static constexpr uint32_t kWords = kCodes / 64;

  Count1 _count1;
  uint8_t _count2_high[kCodes + 1][kCodes / 2];
  uint8_t _count2_low[kCodes + 1][kCodes];
  uint64_t _rows[kWords + 1];
  uint64_t _pairs[kCodes + 1][kWords];
};

template<typename Symbol>
class Candidates {
 public:
  void Add(const Symbol& symbol, uint32_t count) {
    _gains[symbol] += count * Length(symbol);
  }

  template<typename Table>
  void Pick(Table& table, uint32_t limit) {
    _heap.clear();
    _heap.reserve(_gains.size());
    for (const auto& [symbol, gain] : _gains) {
      _heap.push_back(Priority{gain} << kGainShift |
                      Priority{~symbol.num} << kNumShift | Length(symbol));
    }
    _gains.erase(_gains.begin(), _gains.end());
    absl::c_make_heap(_heap);
    table.Clear();
    while (table.count < limit && !_heap.empty()) {
      absl::c_pop_heap(_heap);
      const Priority top = _heap.back();
      _heap.pop_back();
      table.Add(~static_cast<uint64_t>(top >> kNumShift),
                static_cast<uint32_t>(top) & kLengthMask);
    }
  }

 private:
  using Priority = unsigned __int128;

  static constexpr uint32_t kNumShift = 4;
  static constexpr uint32_t kGainShift = kNumShift + 64;
  static constexpr uint32_t kLengthMask = (1 << kNumShift) - 1;

  struct SymbolHash {
    size_t operator()(const Symbol& s) const noexcept {
      return absl::HashOf(s.num, Length(s));
    }
  };

  struct SymbolEq {
    bool operator()(const Symbol& a, const Symbol& b) const noexcept {
      return a.num == b.num && Length(a) == Length(b);
    }
  };

  containers::FlatHashMap<Symbol, uint32_t, SymbolHash, SymbolEq> _gains;
  std::vector<Priority> _heap;
};

template<typename Decompress>
IRS_FORCE_INLINE size_t DecompressEach(const uint8_t* in,
                                       std::span<const uint32_t> sizes,
                                       const uint32_t* gaps, uint8_t* out,
                                       size_t capacity, uint32_t* ends,
                                       Decompress&& decompress) noexcept {
  size_t at = 0;
  for (size_t i = 0; i < sizes.size(); ++i) {
    if (gaps[i] > capacity - at) {
      return kCorrupt;
    }
    at += gaps[i];
    const size_t size = decompress(in, sizes[i], out + at, capacity - at);
    if (size > capacity - at) {
      return kCorrupt;
    }
    at += size;
    in += sizes[i];
    ends[i] = static_cast<uint32_t>(at);
  }
  return at;
}

}  // namespace irs::fsst::detail
