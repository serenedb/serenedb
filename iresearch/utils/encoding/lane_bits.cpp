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

#include "iresearch/utils/encoding/lane_bits.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <type_traits>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

using simd::U32x8;
using simd::U64x4;
using simd::U8x16;
using simd::U8x32;
using simd::U8x64;

inline constexpr size_t kMostRows = bitpack::kBlockValues;
inline constexpr uint8_t kNoId = 0x80;

template<typename Word>
inline constexpr unsigned kLastBit = 8 * sizeof(Word) - 1;

using EachWidth = std::array<uint8_t, kMostRows + kLaneBytes>;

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

template<typename Word>
IRS_FORCE_INLINE const byte_type* FirstWords(const byte_type* in, size_t bit,
                                             const LaneSums<Word>& sums,
                                             Word* at, Word* words) noexcept {
  for (size_t lane = 0; lane != kWordLanes<Word>; ++lane) {
    const unsigned bits = sums[lane] & kLastBit<Word>;
    at[lane] = static_cast<Word>(kLastBit<Word> - bits);
    words[lane] = static_cast<Word>(BitsFrom(in, bit) << 1 << at[lane]);
    bit += bits;
  }
  return in + (bit + 7) / 8;
}

inline constexpr auto kSpread = [] {
  std::array<std::array<uint8_t, 8>, 256> spread{};
  for (size_t mask = 0; mask != spread.size(); ++mask) {
    uint8_t next = 0;
    for (size_t lane = 0; lane != 8; ++lane) {
      spread[mask][lane] = next;
      next = static_cast<uint8_t>(next + (mask >> lane & 1));
    }
  }
  return spread;
}();

template<typename V>
IRS_FORCE_INLINE V Spread(const V& words, size_t mask) noexcept {
  if constexpr (simd::kLanes<V> == 4) {
    mask =
      3 * ((mask & 1) | (mask & 2) << 1 | (mask & 4) << 2 | (mask & 8) << 3);
  }
  const auto index = __builtin_convertvector(
    simd::Load<simd::U8x8>(kSpread[mask].data()), U32x8);
  return std::bit_cast<V>(simd::Permute(std::bit_cast<U32x8>(words), index));
}

IRS_FORCE_INLINE inline U8x64 WidthsPlain(const uint8_t* ids,
                                          const uint8_t* widths, size_t count,
                                          uint8_t* each) noexcept {
  U8x64 sums{};
  const auto table = simd::Load<U8x16>(widths);
  for (size_t i = 0; i < count; i += sizeof(U8x64)) {
    const auto width =
      simd::Join(simd::Lookup16(table, simd::Load<U8x32>(ids + i)),
                 simd::Lookup16(table, simd::Load<U8x32>(ids + i + 32)));
    simd::Store(each + i, width);
    sums += width;
  }
  return sums;
}

template<typename Word>
struct Groups {
  using V = std::conditional_t<sizeof(Word) == sizeof(uint64_t), U64x4, U32x8>;
  using Cell = simd::Element<V>;
  static constexpr size_t kSize = simd::kLanes<V>;
  static constexpr size_t kCount = kWordLanes<Word> / kSize;
  static constexpr Cell kLast = kLastBit<Word>;
  using Words = simd::Vec<Word, kSize>;

  IRS_FORCE_INLINE static V Load(const Word* from) noexcept {
    return __builtin_convertvector(simd::Load<Words>(from), V);
  }

  IRS_FORCE_INLINE static V Load(const uint8_t* from) noexcept
    requires(sizeof(Word) != 1)
  {
    return __builtin_convertvector(
      (simd::Load<simd::Vec<uint8_t, kSize>>(from)), V);
  }

  IRS_FORCE_INLINE static void Store(Word* to, const V& cells) noexcept {
    simd::Store(to, __builtin_convertvector(cells, Words));
  }
};

template<typename Word>
void UnpackPlain(const byte_type* in, size_t bit, const uint8_t* ids,
                 const uint8_t* widths, size_t count, size_t wanted,
                 Word* out) noexcept {
  using G = Groups<Word>;
  using V = typename G::V;
  EachWidth each;
  const auto sums = WidthsPlain(ids, widths, count, each.data());
  Word first_at[kWordLanes<Word>];
  Word first[kWordLanes<Word>];
  const auto* next = FirstWords(in, bit, SumLanes<Word>(sums), first_at, first);
  V at[G::kCount];
  V word[G::kCount];
  for (size_t group = 0; group != G::kCount; ++group) {
    at[group] = G::Load(first_at + group * G::kSize);
    word[group] = G::Load(first + group * G::kSize);
  }
  for (size_t i = 0; i < wanted; i += kWordLanes<Word>) {
#pragma clang loop unroll(full)
    for (size_t group = 0; group != G::kCount; ++group) {
      const size_t from = i + group * G::kSize;
      const auto width = G::Load(each.data() + from);
      const V end = at[group] + width;
      const auto more = end > G::kLast;
      const size_t mask = simd::MoveMask(more);
      const V fresh =
        Spread(G::Load(reinterpret_cast<const Word*>(next)), mask) &
        std::bit_cast<V>(more);
      next += sizeof(Word) * static_cast<size_t>(std::popcount(mask));
      const V value =
        word[group] >> 1 >> at[group] | fresh << (G::kLast - at[group]);
      G::Store(out + from, value & simd::LowBits(width));
      word[group] = more ? fresh : word[group];
      at[group] = end & G::kLast;
    }
  }
}

template<typename Word>
struct Packed {
  const Word* next;
  std::array<Word, kWordLanes<Word>> at;
  std::array<Word, kWordLanes<Word>> word;
};

template<typename Word>
Packed<Word> PackPlain(const Word* values, const uint8_t* each, size_t count,
                       Word* end) noexcept {
  using G = Groups<Word>;
  using V = typename G::V;
  constexpr size_t kLanes = kWordLanes<Word>;
  V at[G::kCount];
  V word[G::kCount];
  for (size_t group = 0; group != G::kCount; ++group) {
    at[group] = V{} + G::kLast;
    word[group] = V{};
  }
  for (size_t i = (count + kLanes - 1) / kLanes * kLanes; i != 0;) {
    i -= kLanes;
    Word whole[kLanes];
    Word more[kLanes];
#pragma clang loop unroll(full)
    for (size_t group = 0; group != G::kCount; ++group) {
      const size_t from = group * G::kSize;
      const auto width = G::Load(each + i + from);
      const auto value = G::Load(values + i + from);
      const V start = (at[group] - width) & G::kLast;
      const auto full = start + width > G::kLast;
      const V low = value << start << 1;
      G::Store(whole + from, word[group] | value >> (G::kLast - start));
      G::Store(more + from, std::bit_cast<V>(full) & 1);
      word[group] = full ? low : word[group] | low;
      at[group] = start;
    }
#pragma clang loop unroll(full)
    for (size_t lane = kLanes; lane-- != 0;) {
      end[-1] = whole[lane];
      end -= more[lane];
    }
  }
  Packed<Word> packed{.next = end};
  for (size_t group = 0; group != G::kCount; ++group) {
    G::Store(packed.at.data() + group * G::kSize, at[group]);
    G::Store(packed.word.data() + group * G::kSize, word[group]);
  }
  return packed;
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
  const Wide<Word>& words, auto mask) noexcept {
  const auto lanes = reinterpret_cast<__m512i>(words);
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

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline U8x64 WidthsWide(
  const uint8_t* ids, const uint8_t* widths, size_t count,
  uint8_t* each) noexcept {
  auto sums = _mm512_setzero_si512();
  const auto table = _mm512_broadcast_i32x4(
    _mm_loadu_si128(reinterpret_cast<const __m128i*>(widths)));
  for (size_t i = 0; i < count; i += sizeof(U8x64)) {
    const auto width = _mm512_shuffle_epi8(table, _mm512_loadu_si512(ids + i));
    _mm512_storeu_si512(each + i, width);
    sums = _mm512_add_epi8(sums, width);
  }
  return reinterpret_cast<U8x64>(sums);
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
IRS_TARGET_AVX512_VBMI2 void UnpackWide(const byte_type* in, size_t bit,
                                        const uint8_t* ids,
                                        const uint8_t* widths, size_t count,
                                        size_t wanted, Word* out) noexcept {
  constexpr Word kLast = kLastBit<Word>;
  alignas(kLaneBytes) EachWidth each;
  const auto sums = WidthsWide(ids, widths, count, each.data());
  Wide<Word> at;
  Wide<Word> word;
  const auto* next =
    FirstWordsWide<Word>(in, bit, SumLanes<Word>(sums), at, word);
  for (size_t i = 0; i < wanted; i += kWordLanes<Word>) {
    const auto width = WidenWide<Word>(each.data() + i);
    const Wide<Word> end = at + width;
    const auto more = end > kLast;
    const auto mask = simd::MoveMask(more);
    const auto fresh = SpreadWide<Word>(LoadWide<Word>(next), mask);
    next += sizeof(Word) * static_cast<size_t>(std::popcount(mask));
    simd::Store(out + i, (word >> 1 >> at | fresh << (kLast - at)) &
                           LowBitsWide<Word>(width));
    word = more ? fresh : word;
    at = end & kLast;
  }
}

template<typename Word>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Word* StoreMasked(
  const Wide<Word>& words, auto mask, Word* end) noexcept {
  const auto lanes = reinterpret_cast<__m512i>(words);
  const auto size = static_cast<unsigned>(std::popcount(mask));
  end -= size;
  const auto taken = static_cast<decltype(mask)>(_bzhi_u32(~0U, size));
  if constexpr (sizeof(Word) == sizeof(uint16_t)) {
    _mm512_mask_storeu_epi16(end, taken,
                             _mm512_maskz_compress_epi16(mask, lanes));
  } else if constexpr (sizeof(Word) == sizeof(uint32_t)) {
    _mm512_mask_storeu_epi32(end, taken,
                             _mm512_maskz_compress_epi32(mask, lanes));
  } else {
    _mm512_mask_storeu_epi64(end, taken,
                             _mm512_maskz_compress_epi64(mask, lanes));
  }
  return end;
}

template<typename Word>
IRS_TARGET_AVX512_VBMI2 Packed<Word> PackWide(const Word* values,
                                              const uint8_t* each, size_t count,
                                              Word* end) noexcept {
  constexpr size_t kLanes = kWordLanes<Word>;
  constexpr Word kLast = kLastBit<Word>;
  Wide<Word> at = Wide<Word>{} + kLast;
  Wide<Word> word{};
  for (size_t i = (count + kLanes - 1) / kLanes * kLanes; i != 0;) {
    i -= kLanes;
    const auto width = WidenWide<Word>(each + i);
    const auto value = LoadWide<Word>(values + i);
    const Wide<Word> start = (at - width) & kLast;
    const auto full = start + width > kLast;
    const Wide<Word> low = value << start << 1;
    end = StoreMasked<Word>(word | value >> (kLast - start),
                            simd::MoveMask(full), end);
    word = full ? low : word | low;
    at = start;
  }
  Packed<Word> packed{.next = end};
  simd::Store(packed.at.data(), at);
  simd::Store(packed.word.data(), word);
  return packed;
}
#endif

}  // namespace

template<typename Word>
void UnpackLanes(const byte_type* in, size_t bit, uint8_t* ids,
                 const uint8_t* widths, size_t count, size_t wanted,
                 Word* out) noexcept {
  std::memset(ids + count, kNoId, kLaneBytes);
#if defined(__x86_64__)
  if (HasAvx512Vbmi2()) {
    UnpackWide(in, bit, ids, widths, count, wanted, out);
    return;
  }
#endif
  UnpackPlain(in, bit, ids, widths, count, wanted, out);
}

template<typename Word>
void PackLanes(Word* values, const uint8_t* ids, const uint8_t* widths,
               size_t count, byte_type* out, size_t bit) noexcept {
  EachWidth padded;
  std::memcpy(padded.data(), ids, count);
  std::memset(padded.data() + count, kNoId, kLaneBytes);
  std::fill_n(values + count, kWordLanes<Word>, Word{0});
  EachWidth each;
  WidthsPlain(padded.data(), widths, count, each.data());
  std::array<Word, kMostRows + kWordLanes<Word>> stream;
  Word* const end = stream.data() + stream.size();
  const auto packed = [&] {
#if defined(__x86_64__)
    if (HasAvx512Vbmi2()) {
      return PackWide(values, each.data(), count, end);
    }
#endif
    return PackPlain(values, each.data(), count, end);
  }();
  BitSink sink{out, bit};
  for (size_t lane = 0; lane != kWordLanes<Word>; ++lane) {
    const auto at = static_cast<unsigned>(packed.at[lane]);
    sink.Put(uint64_t{packed.word[lane]} >> 1 >> at, kLastBit<Word> - at);
    bit += kLastBit<Word> - at;
  }
  std::memcpy(out + (bit + 7) / 8, packed.next,
              static_cast<size_t>(end - packed.next) * sizeof(Word));
}

template void PackLanes(uint16_t*, const uint8_t*, const uint8_t*, size_t,
                        byte_type*, size_t) noexcept;
template void PackLanes(uint32_t*, const uint8_t*, const uint8_t*, size_t,
                        byte_type*, size_t) noexcept;
template void PackLanes(uint64_t*, const uint8_t*, const uint8_t*, size_t,
                        byte_type*, size_t) noexcept;
template void UnpackLanes(const byte_type*, size_t, uint8_t*, const uint8_t*,
                          size_t, size_t, uint16_t*) noexcept;
template void UnpackLanes(const byte_type*, size_t, uint8_t*, const uint8_t*,
                          size_t, size_t, uint32_t*) noexcept;
template void UnpackLanes(const byte_type*, size_t, uint8_t*, const uint8_t*,
                          size_t, size_t, uint64_t*) noexcept;

}  // namespace irs::encoding
