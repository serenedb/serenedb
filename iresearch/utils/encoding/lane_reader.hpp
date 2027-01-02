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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/lane_bits.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding::lanes {

inline constexpr uint8_t kNoId = 0x80;

template<typename Word>
inline constexpr unsigned kLastBit = 8 * sizeof(Word) - 1;

template<typename Word>
using LaneSums = simd::Vec<uint8_t, kWordLanes<Word>>;

template<typename Word, typename V>
IRS_FORCE_INLINE LaneSums<Word> SumLanes(const V& sums) noexcept {
  if constexpr (sizeof(V) == sizeof(LaneSums<Word>)) {
    return sums;
  } else {
    const auto halves = simd::Halves(sums);
    return SumLanes<Word>(halves[0] + halves[1]);
  }
}

IRS_FORCE_INLINE inline uint64_t BitsFrom(const byte_type* in,
                                          size_t bit) noexcept {
  const auto shift = static_cast<unsigned>(bit % 8);
  return ReadAs<uint64_t>(in + bit / 8) >> shift | uint64_t{in[bit / 8 + 8]}
                                                     << 1 << (63 - shift);
}

#if defined(__BMI2__)
IRS_FORCE_INLINE inline const byte_type* FirstHalves(const byte_type* in,
                                                     size_t bit,
                                                     const simd::U8x32& sums,
                                                     uint16_t* at,
                                                     uint16_t* words) noexcept {
  using Halves = simd::Vec<uint16_t, 32>;
  constexpr simd::U8x16 kHighs = {0x00, 0x80, 0xC0, 0xE0, 0xF0, 0xF8,
                                  0xFC, 0xFE, 0xFF, 0xFF, 0xFF, 0xFF,
                                  0xFF, 0xFF, 0xFF, 0xFF};
  constexpr simd::U8x16 kLows = {0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                                 0x00, 0x00, 0x00, 0x80, 0xC0, 0xE0,
                                 0xF0, 0xF8, 0xFC, 0xFE};
  const simd::U8x32 bits = sums & uint8_t{kLastBit<uint16_t>};
  simd::Store(
    at, __builtin_convertvector(uint8_t{kLastBit<uint16_t>} - bits, Halves));
  const Halves tops =
    __builtin_convertvector(simd::Lookup16(kHighs, bits), Halves) << 8 |
    __builtin_convertvector(simd::Lookup16(kLows, bits), Halves);
  constexpr size_t kTogether = sizeof(uint64_t) / sizeof(uint16_t);
  const auto places =
    std::bit_cast<std::array<uint64_t, sizeof(Halves) / sizeof(uint64_t)>>(
      tops);
#pragma clang loop unroll(full)
  for (size_t i = 0; i != places.size(); ++i) {
    const uint64_t some = DepositBits(BitsFrom(in, bit), places[i]);
    std::memcpy(words + i * kTogether, &some, sizeof(some));
    bit += static_cast<size_t>(std::popcount(places[i]));
  }
  return in + (bit + 7) / 8;
}
#endif

template<typename Word>
IRS_FORCE_INLINE const byte_type* FirstWords(const byte_type* in, size_t bit,
                                             const LaneSums<Word>& sums,
                                             Word* at, Word* words) noexcept {
#if defined(__BMI2__)
  if constexpr (sizeof(Word) == sizeof(uint16_t)) {
    return FirstHalves(in, bit, sums, at, words);
  }
#endif
  for (size_t lane = 0; lane != kWordLanes<Word>; ++lane) {
    const unsigned bits = sums[lane] & kLastBit<Word>;
    at[lane] = static_cast<Word>(kLastBit<Word> - bits);
    words[lane] = static_cast<Word>(BitsFrom(in, bit) << 1 << at[lane]);
    bit += bits;
  }
  return in + (bit + 7) / 8;
}

#if defined(__x86_64__)
template<typename Word>
using Wide = simd::Vec<Word, kWordLanes<Word>>;

template<typename Word>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<Word> LoadWide(
  const void* from) noexcept {
  return reinterpret_cast<Wide<Word>>(_mm512_loadu_si512(from));
}

template<typename Word>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<Word> SpreadWide(
  const byte_type* words, auto mask) noexcept {
  const auto lanes = simd::LoadApart(words);
  if constexpr (sizeof(Word) == sizeof(uint16_t)) {
    return reinterpret_cast<Wide<Word>>(_mm512_maskz_expand_epi16(mask, lanes));
  } else if constexpr (sizeof(Word) == sizeof(uint32_t)) {
    return reinterpret_cast<Wide<Word>>(_mm512_maskz_expand_epi32(mask, lanes));
  } else {
    return reinterpret_cast<Wide<Word>>(_mm512_maskz_expand_epi64(mask, lanes));
  }
}

template<typename Word>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<Word> LowBitsWide(
  const Wide<Word>& count) noexcept {
  const auto ones = _mm512_set1_epi64(-1);
  const auto gone =
    reinterpret_cast<__m512i>(static_cast<Word>(kLastBit<Word> + 1) - count);
  if constexpr (sizeof(Word) == sizeof(uint16_t)) {
    return reinterpret_cast<Wide<Word>>(_mm512_srlv_epi16(ones, gone));
  } else if constexpr (sizeof(Word) == sizeof(uint32_t)) {
    return reinterpret_cast<Wide<Word>>(_mm512_srlv_epi32(ones, gone));
  } else {
    return reinterpret_cast<Wide<Word>>(_mm512_srlv_epi64(ones, gone));
  }
}

template<typename Word>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<Word> WidenWide(
  const uint8_t* from) noexcept {
  if constexpr (sizeof(Word) == sizeof(uint16_t)) {
    return reinterpret_cast<Wide<Word>>(_mm512_cvtepu8_epi16(
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(from))));
  } else if constexpr (sizeof(Word) == sizeof(uint32_t)) {
    return reinterpret_cast<Wide<Word>>(_mm512_cvtepu8_epi32(
      _mm_loadu_si128(reinterpret_cast<const __m128i*>(from))));
  } else {
    return reinterpret_cast<Wide<Word>>(_mm512_cvtepu8_epi64(
      _mm_loadl_epi64(reinterpret_cast<const __m128i*>(from))));
  }
}

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline simd::U8x64 WidthsWide(
  const uint8_t* ids, const uint8_t* widths, size_t count,
  uint8_t* each = nullptr) noexcept {
  auto sums = _mm512_setzero_si512();
  const auto table = _mm512_broadcast_i32x4(
    _mm_loadu_si128(reinterpret_cast<const __m128i*>(widths)));
  for (size_t i = 0; i < count; i += sizeof(simd::U8x64)) {
    const auto width = _mm512_shuffle_epi8(table, _mm512_loadu_si512(ids + i));
    if (each) {
      _mm512_storeu_si512(each + i, width);
    }
    sums = _mm512_add_epi8(sums, width);
  }
  return reinterpret_cast<simd::U8x64>(sums);
}

struct Fields {
  __m512i values;
  size_t bits;
};

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Fields CutFields(
  __m512i window, size_t bit, __m512i widths) noexcept {
  const auto zero = _mm512_setzero_si512();
  auto ends = _mm512_add_epi32(widths, _mm512_alignr_epi32(widths, zero, 15));
  ends = _mm512_add_epi32(ends, _mm512_alignr_epi32(ends, zero, 14));
  ends = _mm512_add_epi32(ends, _mm512_alignr_epi32(ends, zero, 12));
  ends = _mm512_add_epi32(ends, _mm512_alignr_epi32(ends, zero, 8));
  const auto place = _mm512_add_epi32(_mm512_sub_epi32(ends, widths),
                                      _mm512_set1_epi32(static_cast<int>(bit)));
  const auto low =
    _mm512_add_epi8(_mm512_shuffle_epi8(
                      _mm512_srli_epi32(place, 3),
                      _mm512_set4_epi32(0x0C0C0C0C, 0x08080808, 0x04040404, 0)),
                    _mm512_set1_epi32(0x03020100));
  const auto high = _mm512_add_epi8(low, _mm512_set1_epi8(4));
  const auto last = _mm512_alignr_epi32(ends, ends, 15);
  return {_mm512_shrdv_epi32(_mm512_permutexvar_epi8(low, window),
                             _mm512_permutexvar_epi8(high, window),
                             _mm512_and_si512(place, _mm512_set1_epi32(7))),
          static_cast<size_t>(_mm_cvtsi128_si32(_mm512_castsi512_si128(last)))};
}

template<typename Word>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline const byte_type* FirstWordsWide(
  const byte_type* in, size_t bit, const LaneSums<Word>& sums, Wide<Word>& at,
  Wide<Word>& words) noexcept {
  const auto bits =
    __builtin_convertvector(sums, Wide<Word>) & Word{kLastBit<Word>};
  at = Word{kLastBit<Word>} - bits;
  if constexpr (sizeof(Word) == sizeof(uint64_t)) {
    alignas(kLaneBytes) Word first_at[kWordLanes<Word>];
    alignas(kLaneBytes) Word first[kWordLanes<Word>];
    const auto* const next = FirstWords(in, bit, sums, first_at, first);
    words = LoadWide<Word>(first);
    return next;
  } else {
    const auto window = _mm512_loadu_si512(in + bit / 8);
    in += bit / 8;
    bit %= 8;
    if constexpr (sizeof(Word) == sizeof(uint32_t)) {
      const auto fields =
        CutFields(window, bit, reinterpret_cast<__m512i>(bits));
      words = reinterpret_cast<Wide<Word>>(fields.values);
      bit += fields.bits;
    } else {
      const auto lanes = reinterpret_cast<__m512i>(bits);
      const auto low = CutFields(
        window, bit, _mm512_cvtepu16_epi32(_mm512_castsi512_si256(lanes)));
      const auto high =
        CutFields(window, bit + low.bits,
                  _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64(lanes, 1)));
      words = reinterpret_cast<Wide<Word>>(_mm512_inserti64x4(
        _mm512_castsi256_si512(_mm512_cvtepi32_epi16(low.values)),
        _mm512_cvtepi32_epi16(high.values), 1));
      bit += low.bits + high.bits;
    }
    words = words << 1 << at;
    return in + (bit + 7) / 8;
  }
}

template<typename Word>
class LaneReader {
 public:
  IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE void Open(
    const byte_type* in, size_t bit, const simd::U8x64& sums) noexcept {
    _next = FirstWordsWide<Word>(in, bit, SumLanes<Word>(sums), _at, _word);
  }

  IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE Wide<Word> Take(
    const Wide<Word>& width) noexcept {
    constexpr Word kLast = kLastBit<Word>;
    const Wide<Word> end = _at + width;
    const auto more = end > kLast;
    const auto mask = simd::MoveMask(more);
    const auto fresh = SpreadWide<Word>(_next, mask);
    _next += sizeof(Word) * static_cast<size_t>(std::popcount(mask));
    const Wide<Word> taken = _word >> 1 >> _at | fresh << (kLast - _at);
    _word = more ? fresh : _word;
    _at = end & kLast;
    return taken;
  }

 private:
  const byte_type* _next;
  Wide<Word> _at;
  Wide<Word> _word;
};
#endif

}  // namespace irs::encoding::lanes
