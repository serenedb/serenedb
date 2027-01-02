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
#include "iresearch/utils/encoding/lane_reader.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

using lanes::kLastBit;
using lanes::kNoId;
using simd::U16x16;
using simd::U32x8;
using simd::U64x4;
using simd::U8x16;
using simd::U8x32;
using simd::U8x64;

inline constexpr size_t kMostRows = bitpack::kBlockValues;
using EachWidth = std::array<uint8_t, kMostRows + kLaneBytes>;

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

inline constexpr auto kSpreadPairs = [] {
  std::array<std::array<uint32_t, 8>, 16> spread{};
  for (size_t mask = 0; mask != spread.size(); ++mask) {
    uint32_t next = 0;
    for (size_t lane = 0; lane != 4; ++lane) {
      spread[mask][2 * lane] = next;
      spread[mask][2 * lane + 1] = next + 1;
      next += (mask >> lane & 1) != 0 ? 2 : 0;
    }
  }
  return spread;
}();

template<typename V>
IRS_FORCE_INLINE V Spread(const V& words, size_t mask) noexcept {
  U32x8 index;
  if constexpr (simd::kLanes<V> == 4) {
    index = simd::Load<U32x8>(kSpreadPairs[mask].data());
  } else {
    index = __builtin_convertvector(
      simd::Load<simd::U8x8>(kSpread[mask].data()), U32x8);
  }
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
  const auto* next =
    lanes::FirstWords(in, bit, lanes::SumLanes<Word>(sums), first_at, first);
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

inline constexpr auto kSpreadHalves = [] {
  std::array<std::array<uint8_t, 16>, 256> spread{};
  for (size_t mask = 0; mask != spread.size(); ++mask) {
    uint8_t next = 0;
    for (size_t lane = 0; lane != 8; ++lane) {
      const bool taken = (mask >> lane & 1) != 0;
      spread[mask][2 * lane] = taken ? next : 0x80;
      spread[mask][2 * lane + 1] = taken ? next + 1 : 0x80;
      next = static_cast<uint8_t>(next + (taken ? 2 : 0));
    }
  }
  return spread;
}();

IRS_FORCE_INLINE inline U16x16 SpreadHalves(const byte_type*& next,
                                            uint16_t mask) noexcept {
  const auto near = static_cast<uint8_t>(mask);
  const auto far = static_cast<uint8_t>(mask >> 8);
  const auto* const second = next + 2 * std::popcount(near);
  const auto words =
    simd::Join(simd::Load<U8x16>(next), simd::Load<U8x16>(second));
  const auto index = simd::Join(simd::Load<U8x16>(kSpreadHalves[near].data()),
                                simd::Load<U8x16>(kSpreadHalves[far].data()));
  next = second + 2 * std::popcount(far);
  return std::bit_cast<U16x16>(simd::Lookup16PerHalf(words, index));
}

#if defined(__aarch64__)
IRS_FORCE_INLINE inline U16x16 ShiftHalves(const U16x16& values,
                                           const U16x16& counts) noexcept {
  const auto value = simd::Halves(values);
  const auto count = simd::Halves(counts);
  const auto shift = [](const auto& from, const auto& by) IRS_FORCE_INLINE {
    return std::bit_cast<simd::Vec<uint16_t, 8>>(
      vshlq_u16(std::bit_cast<uint16x8_t>(from), std::bit_cast<int16x8_t>(by)));
  };
  return simd::Join(shift(value[0], count[0]), shift(value[1], count[1]));
}
#endif

#if defined(__AVX2__)
class HalfCounts {
 public:
  explicit HalfCounts(const uint16_t* counts) noexcept
    : _twice{
        std::bit_cast<U8x32>(simd::Load<U16x16>(counts) * uint16_t{0x0101})} {}

  HalfCounts(const U8x16& table, const uint8_t* ids) noexcept
    : _twice{simd::Lookup16(
        table, std::bit_cast<U8x32>(
                 __builtin_convertvector(simd::Load<U8x16>(ids), U16x16) *
                 uint16_t{0x0101}))} {}

  IRS_FORCE_INLINE U16x16 Above(const HalfCounts& other) const noexcept {
    return std::bit_cast<U16x16>(_twice > other._twice);
  }

  IRS_FORCE_INLINE void Lower(const HalfCounts& other) noexcept {
    _twice = (_twice - other._twice) & uint8_t{0x0F};
  }

  IRS_FORCE_INLINE U16x16 Funnel(const U16x16& high,
                                 const U16x16& low) const noexcept {
    const auto power = Powers<0>();
    return std::bit_cast<U16x16>(_mm256_mulhi_epu16(
             std::bit_cast<__m256i>(high), std::bit_cast<__m256i>(power))) |
           low * power;
  }

  IRS_FORCE_INLINE U16x16 LowBits() const noexcept {
    return Powers<0x70>() - uint16_t{1};
  }

 private:
  template<uint16_t kUnder>
  IRS_FORCE_INLINE U16x16 Powers() const noexcept {
    constexpr U8x16 kPowers = {1, 2, 4, 8, 16, 32, 64, 128};
    const auto index =
      _twice + std::bit_cast<U8x32>(U16x16{} + uint16_t{0xF800 | kUnder});
    return std::bit_cast<U16x16>(simd::Lookup16(kPowers, index));
  }

  U8x32 _twice;
};
#else
class HalfCounts {
 public:
  explicit HalfCounts(const uint16_t* counts) noexcept
    : _counts{simd::Load<U16x16>(counts)} {}

  HalfCounts(const U8x16& table, const uint8_t* ids) noexcept
    : _counts{__builtin_convertvector(
        simd::Lookup16(table, simd::Load<U8x16>(ids)), U16x16)} {}

  IRS_FORCE_INLINE U16x16 Above(const HalfCounts& other) const noexcept {
    return std::bit_cast<U16x16>(_counts > other._counts);
  }

  IRS_FORCE_INLINE void Lower(const HalfCounts& other) noexcept {
    _counts = (_counts - other._counts) & uint16_t{0x0F};
  }

  IRS_FORCE_INLINE U16x16 Funnel(const U16x16& high,
                                 const U16x16& low) const noexcept {
    return ShiftHalves(high, _counts - uint16_t{16}) |
           ShiftHalves(low, _counts);
  }

  IRS_FORCE_INLINE U16x16 LowBits() const noexcept {
    return ShiftHalves(U16x16{} + uint16_t{1}, _counts) - uint16_t{1};
  }

 private:
  U16x16 _counts;
};
#endif

void UnpackHalves(const byte_type* in, size_t bit, const uint8_t* ids,
                  const uint8_t* widths, size_t count, size_t wanted,
                  uint16_t* out) noexcept {
  constexpr size_t kLanes = kWordLanes<uint16_t>;
  constexpr size_t kHalves = simd::kLanes<U16x16>;
  const auto table = simd::Load<U8x16>(widths);
  U8x32 sums{};
  for (size_t i = 0; i < count; i += kLanes) {
    sums += simd::Lookup16(table, simd::Load<U8x32>(ids + i));
  }
  alignas(64) uint16_t left[kLanes];
  alignas(64) uint16_t first[kLanes];
  const auto* next = lanes::FirstWords<uint16_t>(in, bit, sums, left, first);
  for (auto& bits : left) {
    bits = kLastBit<uint16_t> - bits;
  }
  std::array held{HalfCounts{left}, HalfCounts{left + kHalves}};
  std::array word{simd::Load<U16x16>(first),
                  simd::Load<U16x16>(first + kHalves)};
  for (size_t i = 0; i < wanted; i += kLanes) {
#pragma clang loop unroll(full)
    for (size_t group = 0; group != held.size(); ++group) {
      const size_t from = i + group * kHalves;
      const HalfCounts width{table, ids + from};
      const auto more = width.Above(held[group]);
      const auto fresh = SpreadHalves(next, simd::MoveMask(more));
      const auto value = held[group].Funnel(word[group], fresh);
      simd::Store(out + from, value & width.LowBits());
      word[group] = more != 0 ? fresh : word[group];
      held[group].Lower(width);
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
using lanes::LoadWide;
using lanes::Wide;
using lanes::WidenWide;

template<typename Word>
IRS_TARGET_AVX512_VBMI2 void UnpackWide(const byte_type* in, size_t bit,
                                        const uint8_t* ids,
                                        const uint8_t* widths, size_t count,
                                        size_t wanted, Word* out) noexcept {
  alignas(kLaneBytes) EachWidth each;
  const auto sums = lanes::WidthsWide(ids, widths, count, each.data());
  lanes::LaneReader<Word> reader;
  reader.Open(in, bit, sums);
  for (size_t i = 0; i < wanted; i += kWordLanes<Word>) {
    const auto width = WidenWide<Word>(each.data() + i);
    simd::Store(out + i, reader.Take(width) & lanes::LowBitsWide<Word>(width));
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
  if constexpr (sizeof(Word) == sizeof(uint16_t)) {
    UnpackHalves(in, bit, ids, widths, count, wanted, out);
  } else {
    UnpackPlain(in, bit, ids, widths, count, wanted, out);
  }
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
