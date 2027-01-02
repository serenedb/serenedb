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
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/pieces.hpp"
#include "iresearch/utils/memory/huge_page_allocator.hpp"

namespace irs::encoding {
namespace lines {

#if defined(__AVX2__)

using Words = __m256i;

IRS_FORCE_INLINE inline Words Repeat(const byte_type* at) noexcept {
  return _mm256_broadcastq_epi64(
    _mm_loadl_epi64(reinterpret_cast<const __m128i*>(at)));
}

IRS_FORCE_INLINE inline Words LoadWords(const byte_type* at) noexcept {
  return _mm256_load_si256(reinterpret_cast<const __m256i*>(at));
}

IRS_FORCE_INLINE inline Words EqualWhereKept(Words keys, Words text) noexcept {
  return _mm256_cmpeq_epi64(_mm256_sllv_epi64(_mm256_xor_si256(keys, text),
                                              _mm256_srli_epi64(keys, 56)),
                            _mm256_setzero_si256());
}

struct Five {
  static constexpr uint32_t kWays = 5;
  static constexpr uint32_t kBits = 1;
  static constexpr std::array<uint8_t, 5> kKeys{0, 1, 4, 2, 3};
  static constexpr std::array<uint8_t, 5> kRanks{0, 1, 2, 4, 5};

  IRS_FORCE_INLINE static uint64_t Hits(const byte_type* line,
                                        Words text) noexcept {
    const auto near = EqualWhereKept(LoadWords(line), text);
    const auto far = EqualWhereKept(LoadWords(line + 32), text);
    const auto both = static_cast<uint32_t>(
      _mm256_movemask_ps(_mm256_castsi256_ps(_mm256_packs_epi32(near, far))));
    return Opaque(uint64_t{both & 0b00110111U});
  }
};

struct Four {
  static constexpr uint32_t kWays = 4;
  static constexpr uint32_t kBits = 1;

  IRS_FORCE_INLINE static uint64_t Hits(const byte_type* line, Words low,
                                        Words high) noexcept {
    const auto equal =
      _mm256_and_si256(_mm256_cmpeq_epi64(low, LoadWords(line)),
                       EqualWhereKept(LoadWords(line + 32), high));
    return Opaque(uint64_t{
      static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(equal)))});
  }
};

#else

using Words = uint64x2_t;

IRS_FORCE_INLINE inline Words Repeat(const byte_type* at) noexcept {
  return vld1q_dup_u64(reinterpret_cast<const uint64_t*>(at));
}

IRS_FORCE_INLINE inline Words LoadWords(const byte_type* at) noexcept {
  return vld1q_u64(reinterpret_cast<const uint64_t*>(at));
}

IRS_FORCE_INLINE inline Words EqualWhereKept(Words keys, Words text) noexcept {
  return vceqzq_u64(vshlq_u64(veorq_u64(keys, text),
                              vreinterpretq_s64_u64(vshrq_n_u64(keys, 56))));
}

struct Five {
  static constexpr uint32_t kWays = 5;
  static constexpr uint32_t kBits = 8;
  static constexpr std::array<uint8_t, 5> kKeys{0, 1, 2, 3, 4};
  static constexpr std::array<uint8_t, 5> kRanks{0, 1, 2, 3, 4};

  IRS_FORCE_INLINE static uint64_t Hits(const byte_type* line,
                                        Words text) noexcept {
    const auto near = vuzp1q_u32(
      vreinterpretq_u32_u64(EqualWhereKept(LoadWords(line), text)),
      vreinterpretq_u32_u64(EqualWhereKept(LoadWords(line + 16), text)));
    const auto last =
      vreinterpretq_u32_u64(EqualWhereKept(LoadWords(line + 32), text));
    return vget_lane_u64(vreinterpret_u64_u8(vmovn_u16(vuzp1q_u16(
                           vreinterpretq_u16_u32(near),
                           vreinterpretq_u16_u32(vuzp1q_u32(last, last))))),
                         0) &
           0xFFFFFFFFFF;
  }
};

struct Four {
  static constexpr uint32_t kWays = 4;
  static constexpr uint32_t kBits = 16;

  IRS_FORCE_INLINE static uint64_t Hits(const byte_type* line, Words low,
                                        Words high) noexcept {
    const auto equal = [&](size_t i) IRS_FORCE_INLINE {
      return vreinterpretq_u32_u64(
        vandq_u64(vceqq_u64(low, LoadWords(line + 16 * i)),
                  EqualWhereKept(LoadWords(line + 32 + 16 * i), high)));
    };
    return vget_lane_u64(
      vreinterpret_u64_u16(vmovn_u32(vuzp1q_u32(equal(0), equal(1)))), 0);
  }
};

#endif

IRS_FORCE_INLINE inline bool Starts(const byte_type* text,
                                    const byte_type* key) noexcept {
  const auto differ = static_cast<uint32_t>(
    ~simd::MoveMask(simd::Load<Piece>(text) == simd::Load<Piece>(key)));
  return differ << (key[31] & 31) == 0;
}

}  // namespace lines

enum class Inserted : uint8_t {
  Yes,
  Known,
  NoRoom,
};

struct ParseRun {
  const byte_type* at;
  const byte_type* end;
  uint16_t* begin;
  uint16_t* out;
};

class PieceFinder {
 public:
  PieceFinder() : _arena(kArenaBytes) {}

  void SizeFor(uint32_t pieces) noexcept {
    _threes_mask = MaskFor(pieces / 2, 1, 8, kThreesBits);
    _mids_mask = MaskFor(pieces, 8, 64, kMidsBits);
    _longs_mask = MaskFor(pieces, 8, 64, kLongsBits);
    _fars_mask = MaskFor(pieces, 8, 64, kFarsBits);
  }

  void Clear();

  void SetSingles(std::span<const uint32_t, 256> singles);

  Inserted Insert(const Piece& piece, uint32_t size, uint32_t code);

  template<bool kFar>
  IRS_FORCE_INLINE uint32_t Find(const byte_type* at) const noexcept {
    return Find<kFar>(ViewOf(), at);
  }

  template<size_t kLanes>
  void Parse(std::span<ParseRun> runs, bool far) const;

 private:
  using Mid = lines::Five;
  using Long = lines::Four;

  static constexpr uint32_t kFarWays = 2;

  static constexpr uint32_t kThreesBits = 17;
  static constexpr uint32_t kMidsBits = 18;
  static constexpr uint32_t kLongsBits = 18;
  static constexpr uint32_t kFarsBits = 18;

  static constexpr size_t kThrees = size_t{1} << 18;
  static constexpr size_t kMids = kThrees + (size_t{1} << kThreesBits);
  static constexpr size_t kLongs = kMids + (size_t{1} << kMidsBits);
  static constexpr size_t kLongMatches = kLongs + (size_t{1} << kLongsBits);
  static constexpr size_t kFars =
    kLongMatches + (size_t{1} << (kLongsBits - 2));
  static constexpr size_t kFarMatches = kFars + (size_t{1} << kFarsBits);
  static constexpr size_t kArenaBytes =
    kFarMatches + (size_t{1} << (kFarsBits - 3));

  static constexpr uint32_t kMixLow = 0x9E3779B1;
  static constexpr uint32_t kMixHigh = 0x85EBCA77;
  static constexpr uint64_t kMixFar = 0x9E3779B97F4A7C15;

  static constexpr uint64_t kFreeThree = uint64_t{1} << 32;
  static constexpr uint64_t kFreeMid = ~uint64_t{0} >> 8;
  static constexpr uint64_t kFreeLow = ~uint64_t{0};
  static constexpr uint64_t kFreeHigh = uint64_t{8} << 56;

  struct View {
    const byte_type* arena;
    uint32_t threes_mask;
    uint32_t mids_mask;
    uint32_t longs_mask;
    uint32_t fars_mask;
  };

  View ViewOf() const noexcept {
    return {_arena.data(), _threes_mask, _mids_mask, _longs_mask, _fars_mask};
  }

  static uint32_t MaskFor(uint32_t slots, uint32_t ways, uint32_t bytes,
                          uint32_t most_bits) noexcept {
    uint32_t lines = 2;
    while (lines * ways < slots && lines * bytes < 1U << most_bits) {
      lines *= 2;
    }
    return (lines - 1) * bytes;
  }

  IRS_FORCE_INLINE static uint32_t ThreeSlot(uint32_t mask,
                                             uint64_t low) noexcept {
    return static_cast<uint32_t>(low << 8) * kMixLow >> (32 - kThreesBits) &
           mask;
  }

  IRS_FORCE_INLINE static uint32_t MidLine(uint32_t mask,
                                           uint64_t low) noexcept {
    return static_cast<uint32_t>(low) * kMixLow >> (32 - kMidsBits) & mask;
  }

  IRS_FORCE_INLINE static uint32_t MixEight(uint64_t low) noexcept {
    return static_cast<uint32_t>(low) * kMixLow +
           static_cast<uint32_t>(low >> 32) * kMixHigh;
  }

  IRS_FORCE_INLINE static uint32_t LongLine(uint32_t mask,
                                            uint32_t mixed) noexcept {
    return mixed >> (32 - kLongsBits) & mask;
  }

  IRS_FORCE_INLINE static uint32_t FarLine(uint32_t mask, uint32_t mixed,
                                           uint64_t high) noexcept {
    return (mixed + static_cast<uint32_t>(high * kMixFar >> 32)) >>
             (32 - kFarsBits) &
           mask;
  }

  IRS_FORCE_INLINE static size_t MidMatch(size_t line, size_t rank) noexcept {
    return kMids + line + 40 + 4 * rank;
  }

  IRS_FORCE_INLINE static size_t LongMatch(size_t line, size_t rank) noexcept {
    return kLongMatches + line / 4 + 4 * rank;
  }

  IRS_FORCE_INLINE static size_t FarMatch(size_t line, size_t rank) noexcept {
    return kFarMatches + line / 8 + 4 * rank;
  }

  template<typename Line>
  IRS_FORCE_INLINE static size_t RankOf(uint64_t hits) noexcept {
    return static_cast<size_t>(std::countr_zero(hits)) / Line::kBits;
  }

  template<bool kFar>
  IRS_FORCE_INLINE static uint32_t Find(const View& view,
                                        const byte_type* at) noexcept {
    const auto* const arena = view.arena;
    const uint64_t text = Opaque(ReadAs<uint64_t>(at));
    const uint32_t mixed = MixEight(text);
    const size_t mid = MidLine(view.mids_mask, text);
    const size_t line = LongLine(view.longs_mask, mixed);
    const auto low = ReadAs<uint32_t>(at);
    const auto text_low = lines::Repeat(at);
    const auto text_high = lines::Repeat(at + 8);
    size_t found = 4 * (low & 0xFFFF);
    const size_t three = kThrees + ThreeSlot(view.threes_mask, text);
    found = ReadAs<uint32_t>(arena + three + 4) == low << 8 ? three : found;
    const uint64_t mid_hits = Mid::Hits(arena + kMids + mid, text_low);
    const size_t in_mid = MidMatch(mid, RankOf<Mid>(mid_hits));
    found = mid_hits != 0 ? in_mid : found;
    const uint64_t long_hits =
      Long::Hits(arena + kLongs + line, text_low, text_high);
    const size_t in_long = LongMatch(line, RankOf<Long>(long_hits));
    found = long_hits != 0 ? in_long : found;
    if constexpr (kFar) {
      const size_t far =
        FarLine(view.fars_mask, mixed, ReadAs<uint64_t>(at + 8));
#pragma clang loop unroll(full)
      for (size_t way = kFarWays; way-- > 0;) {
        const size_t in_far = FarMatch(far, way);
        found = __builtin_unpredictable(
                  lines::Starts(at, arena + kFars + far + 32 * way))
                  ? in_far
                  : found;
      }
    }
    return ReadAs<uint32_t>(arena + found);
  }

  Inserted AddThree(uint64_t low, uint32_t match);
  Inserted AddMid(uint64_t low, uint32_t match);
  Inserted AddLong(uint64_t low, uint64_t high, uint32_t match);
  Inserted AddFar(const Piece& piece, uint64_t low, uint64_t high,
                  uint32_t match);

  HugePageVector<byte_type> _arena;
  uint32_t _threes_mask = 0;
  uint32_t _mids_mask = 0;
  uint32_t _longs_mask = 0;
  uint32_t _fars_mask = 0;
};

}  // namespace irs::encoding
