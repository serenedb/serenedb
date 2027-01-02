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

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/sort/top_k.hpp"

namespace irs::fsst::detail {

inline constexpr uint32_t kMaxLength = 8;
inline constexpr uint64_t kVersion = 20190218;
inline constexpr uint64_t kCorruptSymbol = 32774747032022883ULL;
// 32 bits, because AVX-512 multiplies 32-bit numbers in one step and 64-bit
// ones in three
inline constexpr uint32_t kSlotMultiplier = 0x85EBCA77;

template<uint32_t kSlotBits>
IRS_FORCE_INLINE constexpr size_t SlotOf(uint32_t start) noexcept {
  return start * kSlotMultiplier >> (32 - kSlotBits);
}

constexpr uint64_t NextRandom(uint64_t last) noexcept {
  constexpr uint64_t kPrime = 2971215073;
  return last * kPrime ^ last * kPrime >> 15;
}

IRS_FORCE_INLINE inline uint64_t KeptBits(uint64_t word) noexcept {
  return ~uint64_t{0} >> static_cast<uint8_t>(word);
}

//! Up to eight bytes and, in one word, their length, their code and how many
//! bits of the eight bytes they leave unused, from the highest bits down. Two
//! words compare like the lengths, and a free slot of a hash table is above
//! them all.
template<typename Word, uint32_t kCodeMask>
struct PackedSymbol {
  static constexpr Word kFree = (Word{15} << 28) | (Word{kCodeMask} << 16);

  static constexpr Word Pack(uint32_t code, uint32_t length) noexcept {
    return (Word{length} << 28) | (Word{code} << 16) |
           ((kMaxLength - length) * 8);
  }
  IRS_FORCE_INLINE static PackedSymbol Of(const uint8_t* begin,
                                          const uint8_t* end) noexcept {
    const auto length =
      std::min(kMaxLength, static_cast<uint32_t>(end - begin));
    return {.num = LoadPartial64(begin, length),
            .word = Pack(kCodeMask, length)};
  }
  //! Takes the symbol unless the slot has one
  IRS_FORCE_INLINE bool Claim(const PackedSymbol& s) noexcept {
    if (word < kFree) {
      return false;
    }
    *this = {.num = s.num & KeptBits(s.word), .word = s.word};
    return true;
  }

  IRS_FORCE_INLINE friend uint32_t Length(const PackedSymbol& s) noexcept {
    return static_cast<uint32_t>(s.word >> 28);
  }
  IRS_FORCE_INLINE friend uint32_t Code(const PackedSymbol& s) noexcept {
    return static_cast<uint32_t>(s.word >> 16) & kCodeMask;
  }
  IRS_FORCE_INLINE friend PackedSymbol Concat(const PackedSymbol& a,
                                              const PackedSymbol& b) noexcept {
    return {
      .num = (b.num << (8 * Length(a))) | a.num,
      .word = Pack(kCodeMask, std::min(kMaxLength, Length(a) + Length(b))),
    };
  }

  uint64_t num = 0;
  Word word = 0;
};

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
    const uint32_t length = Length(symbol);
    _gains[{symbol.num, length}] += count * length;
  }

  template<typename Table>
  void Pick(Table& table, uint32_t limit) {
    _ranked.clear();
    _ranked.reserve(_gains.size());
    for (const auto& [symbol, gain] : _gains) {
      const auto& [num, length] = symbol;
      _ranked.push_back(Priority{gain} << kGainShift |
                        Priority{~num} << kNumShift | length);
    }
    containers::EmptyFor(_gains, _gains.size());
    table.Clear();
    ordering::VisitBest(std::span{_ranked}, 2 * size_t{limit}, std::greater{},
                        [&](Priority best) {
                          table.Add(~static_cast<uint64_t>(best >> kNumShift),
                                    static_cast<uint32_t>(best) & kLengthMask);
                          return table.count < limit;
                        });
  }

 private:
  using Priority = unsigned __int128;

  static constexpr uint32_t kNumShift = 4;
  static constexpr uint32_t kGainShift = kNumShift + 64;
  static constexpr uint32_t kLengthMask = (1 << kNumShift) - 1;

  containers::FlatHashMap<std::pair<uint64_t, uint32_t>, uint32_t> _gains;
  std::vector<Priority> _ranked;
};

}  // namespace irs::fsst::detail
