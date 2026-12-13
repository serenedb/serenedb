////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <roaring/bitset_util.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/bit_utils.hpp>
#include <type_traits>
#include <utility>
#ifdef __AVX2__
#include <immintrin.h>
#endif

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs {

using UnalignedWord [[gnu::aligned(1)]] = uint64_t;

template<typename T>
consteval uint32_t BitsRequired() noexcept {
  return sizeof(T) * 8U;
}

template<typename T>
IRS_FORCE_INLINE constexpr size_t BitsRequired(size_t n) noexcept {
  return BitsRequired<T>() * n;
}

template<typename T>
IRS_FORCE_INLINE constexpr T PopBit(T v) noexcept {
  SDB_ASSERT(v);
  return v & (v - 1);
}

IRS_FORCE_INLINE constexpr uint64_t SelectInWord(uint64_t bits,
                                                 uint64_t rank) noexcept {
  SDB_ASSERT(rank < static_cast<uint64_t>(std::popcount(bits)));
  uint64_t at = 0;
  for (uint64_t width = 32; width != 0; width /= 2) {
    const auto low =
      static_cast<uint64_t>(std::popcount(bits & ((uint64_t{1} << width) - 1)));
    if (rank >= low) {
      rank -= low;
      bits >>= width;
      at += width;
    }
  }
  return at;
}

IRS_FORCE_INLINE constexpr uint64_t HeadMask(uint64_t begin) noexcept {
  return ~uint64_t{0} << (begin % BitsRequired<uint64_t>());
}

IRS_FORCE_INLINE constexpr uint64_t TailMask(uint64_t end) noexcept {
  return ~uint64_t{0} >> ((~end + 1) % BitsRequired<uint64_t>());
}

template<typename Visit>
IRS_FORCE_INLINE void ForEachSetBit(uint64_t word, Visit&& visit) {
  for (; word != 0; word = PopBit(word)) {
    visit(static_cast<uint32_t>(std::countr_zero(word)));
  }
}

inline constexpr size_t kHarleySealWords = 256;

#ifdef __AVX2__
inline bool HasRoaringAvx512() noexcept {
  static const bool kHas = (roaring::internal::croaring_hardware_support() &
                            roaring::internal::ROARING_SUPPORTS_AVX512) != 0;
  return kHas;
}
#endif

inline uint64_t CountBits(const uint64_t* IRS_RESTRICT words,
                          size_t count) noexcept {
  uint64_t total = 0;
  size_t w = 0;
#ifdef __AVX2__
  if (count >= kHarleySealWords) {
    if (HasRoaringAvx512()) {
      w = count / 8 * 8;
      total = roaring::internal::avx512_vpopcount(
        reinterpret_cast<const __m512i*>(words), count / 8);
    } else {
      w = count / 4 * 4;
      total = roaring::internal::avx2_harley_seal_popcount256(
        reinterpret_cast<const __m256i*>(words), count / 4);
    }
  }
#endif
  for (; w != count; ++w) {
    total += static_cast<uint64_t>(std::popcount(words[w]));
  }
  return total;
}

inline IRS_FORCE_INLINE uint64_t CountBitRange(
  const uint64_t* IRS_RESTRICT words, uint64_t begin, uint64_t end) noexcept {
  constexpr auto kBits = BitsRequired<uint64_t>();
  SDB_ASSERT(begin < end);
  const auto first = begin / kBits;
  const auto last = (end - 1) / kBits;
  if (first == last) {
    return static_cast<uint64_t>(
      std::popcount(words[first] & HeadMask(begin) & TailMask(end)));
  }
  return static_cast<uint64_t>(std::popcount(words[first] & HeadMask(begin))) +
         CountBits(words + first + 1, last - first - 1) +
         static_cast<uint64_t>(std::popcount(words[last] & TailMask(end)));
}

inline IRS_FORCE_INLINE uint64_t
NextSetBit(const UnalignedWord* IRS_RESTRICT words, uint64_t from,
           uint64_t count) noexcept {
  constexpr auto kBits = BitsRequired<uint64_t>();
  SDB_ASSERT(from < count * kBits);
  auto w = from / kBits;
  uint64_t bits = words[w] & HeadMask(from);
  while (bits == 0) {
    if (++w == count) {
      return count * kBits;
    }
    bits = words[w];
  }
  return w * kBits + static_cast<uint64_t>(std::countr_zero(bits));
}

template<typename Word, typename Apply>
IRS_FORCE_INLINE void ApplyShifted(Word* IRS_RESTRICT dst, uint64_t begin,
                                   const UnalignedWord* IRS_RESTRICT src,
                                   uint32_t words, Apply&& apply) noexcept {
  constexpr auto kBits = BitsRequired<uint64_t>();
  SDB_ASSERT(words != 0);
  dst += begin / kBits;
  const auto shift = static_cast<uint32_t>(begin % kBits);
  if (shift == 0) {
    for (uint32_t i = 0; i != words; ++i) {
      apply(dst[i], src[i]);
    }
    return;
  }
  uint64_t carry = 0;
  for (uint32_t i = 0; i != words; ++i) {
    const uint64_t word = src[i];
    apply(dst[i], (word << shift) | carry);
    carry = word >> (kBits - shift);
  }
  apply(dst[words], carry);
}

inline IRS_FORCE_INLINE void OrBlock(uint64_t* IRS_RESTRICT dst, uint64_t begin,
                                     const UnalignedWord* IRS_RESTRICT src,
                                     uint32_t words) noexcept {
  ApplyShifted(dst, begin, src, words,
               [](uint64_t& word, uint64_t bits)
                 IRS_FORCE_INLINE { word |= bits; });
}

inline IRS_FORCE_INLINE void ClearBlock(uint64_t* IRS_RESTRICT dst,
                                        uint64_t begin,
                                        const UnalignedWord* IRS_RESTRICT src,
                                        uint32_t words) noexcept {
  ApplyShifted(dst, begin, src, words,
               [](uint64_t& word, uint64_t bits)
                 IRS_FORCE_INLINE { word &= ~bits; });
}

inline IRS_FORCE_INLINE uint64_t
CountBlock(const uint64_t* IRS_RESTRICT dst, uint64_t begin,
           const UnalignedWord* IRS_RESTRICT src, uint32_t words) noexcept {
  uint64_t total = 0;
  ApplyShifted(dst, begin, src, words,
               [&](uint64_t word, uint64_t bits) IRS_FORCE_INLINE {
                 total += static_cast<uint64_t>(std::popcount(word & bits));
               });
  return total;
}

template<typename T>
IRS_FORCE_INLINE simd::Vec<T, 8> BytePositions(uint8_t byte) noexcept {
  return __builtin_convertvector(
    simd::Load<simd::U8x8>(duckdb::SET_BIT_POSITIONS[byte].data()),
    simd::Vec<T, 8>);
}

template<typename T>
IRS_FORCE_INLINE uint32_t CompressStore(T* IRS_RESTRICT out,
                                        simd::Vec<T, 8> lanes,
                                        uint32_t mask) noexcept {
  static_assert(sizeof(T) == sizeof(uint32_t));
  SDB_ASSERT(mask < 256);
  simd::Store(
    out,
    simd::Permute(lanes, BytePositions<uint32_t>(static_cast<uint8_t>(mask))));
  return static_cast<uint32_t>(std::popcount(mask));
}

inline constexpr auto kLanePairMasks = [] {
  std::array<uint8_t, 16> t{};
  for (uint32_t mask = 0; mask != t.size(); ++mask) {
    for (uint32_t lane = 0; lane != 4; ++lane) {
      if (mask & (1U << lane)) {
        t[mask] |= static_cast<uint8_t>(3U << (2 * lane));
      }
    }
  }
  return t;
}();

template<typename T>
IRS_FORCE_INLINE uint32_t CompressStore(T* IRS_RESTRICT out,
                                        simd::Vec<T, 4> lanes,
                                        uint32_t mask) noexcept {
  static_assert(sizeof(T) == sizeof(uint64_t));
  SDB_ASSERT(mask < 16);
#if defined(__AVX2__) || defined(__ARM_NEON)
  CompressStore(reinterpret_cast<uint32_t*>(out),
                std::bit_cast<simd::U32x8>(lanes), kLanePairMasks[mask]);
#else
  uint32_t kept = 0;
  for (uint32_t lane = 0; lane != 4; ++lane) {
    out[kept] = lanes[lane];
    kept += (mask >> lane) & 1;
  }
#endif
  return static_cast<uint32_t>(std::popcount(mask));
}

inline constexpr uint32_t kSparseWordBits = 8;
inline constexpr uint32_t kUnrolledBits = 4;

IRS_FORCE_INLINE constexpr uint64_t BytePrefixes(uint64_t word) noexcept {
  uint64_t counts = word - ((word >> 1) & 0x5555555555555555ULL);
  counts =
    (counts & 0x3333333333333333ULL) + ((counts >> 2) & 0x3333333333333333ULL);
  counts = (counts + (counts >> 4)) & 0x0F0F0F0F0F0F0F0FULL;
  return (counts * 0x0101010101010101ULL) << 8;
}

template<typename T>
IRS_FORCE_INLINE T* MaterializeSparse(T base, uint64_t word,
                                      T* IRS_RESTRICT out) noexcept {
  const auto bits = static_cast<uint32_t>(std::popcount(word));
  for (uint32_t k = 0; k != kUnrolledBits; ++k) {
    out[k] = static_cast<T>(base + std::countr_zero(word));
    word &= word - 1;
  }
  if (bits <= kUnrolledBits) [[likely]] {
    return out + bits;
  }
  out += kUnrolledBits;
  ForEachSetBit(word, [&](uint32_t bit) IRS_FORCE_INLINE {
    *out++ = static_cast<T>(base + bit);
  });
  return out;
}

template<typename T>
IRS_FORCE_INLINE T* MaterializeBits(T base, uint64_t word,
                                    T* IRS_RESTRICT out) noexcept {
  static_assert(sizeof(T) == sizeof(uint16_t) || sizeof(T) == sizeof(uint32_t));
  const auto prefix = BytePrefixes(word);
  for (uint32_t b = 0; b != sizeof(word); ++b) {
    const auto mask = static_cast<uint8_t>(word >> (b * 8));
    simd::Store(out + ((prefix >> (b * 8)) & 0xFF),
                BytePositions<T>(mask) + static_cast<T>(base + b * 8));
  }
  return out + std::popcount(word);
}

inline IRS_FORCE_INLINE uint64_t HeldWords(const uint64_t* IRS_RESTRICT words,
                                           size_t count) noexcept {
  SDB_ASSERT(count <= BitsRequired<uint64_t>());
  uint64_t held = 0;
  for (size_t w = 0; w != count; ++w) {
    held |= uint64_t{words[w] != 0} << w;
  }
  return held;
}

template<typename T>
IRS_FORCE_INLINE T* MaterializeWords(T base, const uint64_t* IRS_RESTRICT words,
                                     size_t count,
                                     T* IRS_RESTRICT out) noexcept {
  for (auto held = HeldWords(words, count); held != 0; held = PopBit(held)) {
    const auto w = static_cast<size_t>(std::countr_zero(held));
    const auto word = words[w];
    const auto at = static_cast<T>(base + w * BitsRequired<uint64_t>());
    out = static_cast<uint32_t>(std::popcount(word)) > kSparseWordBits
            ? MaterializeBits(at, word, out)
            : MaterializeSparse(at, word, out);
  }
  return out;
}

inline IRS_FORCE_INLINE uint32_t* MaterializeWord(uint32_t offset,
                                                  uint64_t word,
                                                  uint32_t* IRS_RESTRICT out) {
  if (word == 0) {
    return out;
  }
  out = MaterializeBits(offset, word, out);
  simd::Store(out, simd::U32x8{} + offset);
  return out;
}

#ifdef __AVX2__
inline IRS_FORCE_INLINE IRS_TARGET_AVX512 __m512i OpaqueZero() noexcept {
  __m512i zero = _mm512_setzero_si512();
  asm("" : "+v"(zero));
  return zero;
}
#endif

inline IRS_FORCE_INLINE IRS_TARGET_AVX512 uint32_t* MaterializeWord16(
  uint32_t offset, uint64_t word, uint32_t* out) noexcept {
#ifdef __AVX2__
  const __m512i lanes =
    _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
  const __m512i zero = OpaqueZero();
  for (uint32_t q = 0; q != 4; ++q) {
    const auto mask = static_cast<__mmask16>(word >> (16 * q));
    _mm512_storeu_si512(
      out, _mm512_mask_compress_epi32(
             zero, mask,
             _mm512_add_epi32(
               lanes, _mm512_set1_epi32(static_cast<int>(offset + 16 * q)))));
    out += std::popcount(mask);
  }
  return out;
#else
  return MaterializeBits(offset, word, out);
#endif
}

template<bool Clear>
using RangeWord = std::conditional_t<Clear, uint64_t, const uint64_t>;

#ifdef __AVX2__
template<bool Clear>
inline IRS_TARGET_AVX512 uint32_t* MaterializeCompressWords(
  uint32_t base, RangeWord<Clear>* IRS_RESTRICT words, size_t count,
  uint32_t* IRS_RESTRICT out) noexcept {
  for (size_t w = 0; w != count; ++w) {
    if (const auto word = words[w]; word != 0) {
      if constexpr (Clear) {
        words[w] = 0;
      }
      out = MaterializeWord16(
        base + static_cast<uint32_t>(BitsRequired<uint64_t>(w)), word, out);
    }
  }
  return out;
}
#endif

template<bool Clear>
IRS_FORCE_INLINE uint32_t* MaterializeBitsWords(
  uint32_t offset, RangeWord<Clear>* IRS_RESTRICT words, size_t count,
  uint32_t* IRS_RESTRICT out) noexcept {
  for (size_t w = 0; w != count; ++w) {
    const auto word = words[w];
    if (word == 0) {
      continue;
    }
    if constexpr (Clear) {
      words[w] = 0;
    }
    out = MaterializeBits(
      offset + static_cast<uint32_t>(BitsRequired<uint64_t>(w)), word, out);
  }
  return out;
}

template<bool Clear = false>
IRS_FORCE_INLINE uint32_t* MaterializeDense(
  uint32_t offset, RangeWord<Clear>* IRS_RESTRICT words, size_t count,
  uint32_t* IRS_RESTRICT out) noexcept {
#ifdef __AVX2__
  if (HasAvx512()) {
    return MaterializeCompressWords<Clear>(offset, words, count, out);
  }
#endif
  return MaterializeBitsWords<Clear>(offset, words, count, out);
}

template<bool Clear = false>
IRS_FORCE_INLINE uint32_t* MaterializeRange(
  uint32_t offset, RangeWord<Clear>* IRS_RESTRICT words, size_t count,
  uint32_t* IRS_RESTRICT out) noexcept {
  out = MaterializeDense<Clear>(offset, words, count, out);
  simd::Store(out, simd::U32x8{} + offset);
  return out;
}

inline constexpr size_t kSparseMaskBits = 3;

inline uint32_t* CompressWordBytes(const uint32_t* values,
                                   const uint64_t* IRS_RESTRICT words,
                                   size_t count, uint32_t* out) noexcept {
  for (size_t w = 0; w != count; ++w) {
    const auto word = words[w];
    if (word == 0) {
      continue;
    }
    for (uint32_t b = 0; b != sizeof(word); ++b) {
      out += CompressStore(
        out,
        simd::Load<simd::U32x8>(values + BitsRequired<uint64_t>(w) + 8 * b),
        static_cast<uint8_t>(word >> (8 * b)));
    }
  }
  return out;
}

#ifdef __AVX2__
inline IRS_TARGET_AVX512 uint32_t* CompressWords16(
  const uint32_t* values, const uint64_t* IRS_RESTRICT words, size_t count,
  uint32_t* out) noexcept {
  const __m512i zero = OpaqueZero();
  for (size_t w = 0; w != count; ++w) {
    const auto word = words[w];
    if (word == 0) {
      continue;
    }
    for (uint32_t q = 0; q != 4; ++q) {
      const auto mask = static_cast<__mmask16>(word >> (16 * q));
      _mm512_storeu_si512(
        out,
        _mm512_mask_compress_epi32(
          zero, mask,
          _mm512_loadu_si512(values + BitsRequired<uint64_t>(w) + 16 * q)));
      out += std::popcount(mask);
    }
  }
  return out;
}
#endif

inline uint32_t* MaterializeMask(uint32_t base,
                                 const uint64_t* IRS_RESTRICT words,
                                 size_t count, size_t bits,
                                 uint32_t* IRS_RESTRICT out) noexcept {
  if (bits > kSparseMaskBits * count) {
    return MaterializeDense(base, words, count, out);
  }
  constexpr size_t kChunk = BitsRequired<uint64_t>();
  for (size_t chunk = 0; chunk < count; chunk += kChunk) {
    out = MaterializeWords(
      base + static_cast<uint32_t>(BitsRequired<uint64_t>(chunk)),
      words + chunk, std::min(count - chunk, kChunk), out);
  }
  return out;
}

inline uint32_t* CompressMask(const uint32_t* values,
                              const uint64_t* IRS_RESTRICT words, size_t count,
                              size_t bits, uint32_t* out) noexcept {
  if (bits <= kSparseMaskBits * count) {
    constexpr size_t kChunk = BitsRequired<uint64_t>();
    for (size_t chunk = 0; chunk < count; chunk += kChunk) {
      for (auto held =
             HeldWords(words + chunk, std::min(count - chunk, kChunk));
           held != 0; held = PopBit(held)) {
        const auto w = chunk + static_cast<size_t>(std::countr_zero(held));
        const auto* word_values = values + BitsRequired<uint64_t>(w);
        ForEachSetBit(words[w], [&](uint32_t bit) IRS_FORCE_INLINE {
          *out++ = word_values[bit];
        });
      }
    }
    return out;
  }
#ifdef __AVX2__
  if (HasAvx512()) {
    return CompressWords16(values, words, count, out);
  }
#endif
  return CompressWordBytes(values, words, count, out);
}

template<typename T>
IRS_FORCE_INLINE constexpr void SetBit(T& value, size_t bit) noexcept {
  static_assert(std::is_unsigned_v<T>);
  value |= (T(1) << bit);
}

template<typename T>
IRS_FORCE_INLINE constexpr void UnsetBit(T& value, size_t bit) noexcept {
  static_assert(std::is_unsigned_v<T>);
  auto mask = T(1) << bit;
  if !consteval {
    if (!__builtin_constant_p(bit)) {
      mask = Opaque(mask);
    }
  }
  value &= ~mask;
}

template<typename T>
IRS_FORCE_INLINE constexpr void SetBit(T& value, size_t bit,
                                       bool set) noexcept {
  set ? SetBit(value, bit) : UnsetBit(value, bit);
}

template<typename T>
IRS_FORCE_INLINE constexpr void UnsetBit(T& value, size_t bit,
                                         bool unset) noexcept {
  if (unset) {
    UnsetBit(value, bit);
  }
}

template<typename T>
IRS_FORCE_INLINE constexpr bool CheckBit(T value, size_t bit) noexcept {
  static_assert(std::is_unsigned_v<T>);
  return (value & (T(1) << bit)) != 0;
}

template<unsigned Offset, typename T>
IRS_FORCE_INLINE constexpr T Rol(T value) noexcept {
  static_assert(Offset >= 0 && Offset <= sizeof(T) * 8, "Offset out of range");
  return (value << Offset) | (value >> (sizeof(T) * 8 - Offset));
}

template<unsigned Offset, typename T>
IRS_FORCE_INLINE constexpr T Ror(T value) noexcept {
  static_assert(Offset >= 0 && Offset <= sizeof(T) * 8, "Offset out of range");
  return (value >> Offset) | (value << (sizeof(T) * 8 - Offset));
}

// static_assert that signed right shift works as expected
static_assert(static_cast<uint32_t>(INT32_C(-1) >> 31) == UINT32_C(0xFFFFFFFF));
static_assert(static_cast<uint64_t>(INT64_C(-1) >> 63) ==
              UINT64_C(0xFFFFFFFFFFFFFFFF));

template<typename T>
struct EnumBitwiseTraits {
  static_assert(std::is_enum_v<T>);

  static constexpr T Or(T lhs, T rhs) noexcept {
    return static_cast<T>(std::to_underlying(lhs) | std::to_underlying(rhs));
  }

  static constexpr T Xor(T lhs, T rhs) noexcept {
    return static_cast<T>(std::to_underlying(lhs) ^ std::to_underlying(rhs));
  }

  static constexpr T And(T lhs, T rhs) noexcept {
    return static_cast<T>(std::to_underlying(lhs) & std::to_underlying(rhs));
  }

  static constexpr T Not(T v) noexcept {
    return static_cast<T>(~std::to_underlying(v));
  }
};

template<typename T>
inline constexpr T EnumBitwiseOr(T lhs, T rhs) noexcept {
  return EnumBitwiseTraits<T>::Or(lhs, rhs);
}

template<typename T>
inline constexpr T EnumBitwiseXor(T lhs, T rhs) noexcept {
  return EnumBitwiseTraits<T>::Xor(lhs, rhs);
}

template<typename T>
inline constexpr T EnumBitwiseAnd(T lhs, T rhs) noexcept {
  return EnumBitwiseTraits<T>::And(lhs, rhs);
}

template<typename T>
inline constexpr T EnumBitwiseNot(T v) noexcept {
  return EnumBitwiseTraits<T>::Not(v);
}

}  // namespace irs

// TODO(mbkkt) PLEASE DON'T USE IT!
//  For an example, you have enum with 1 and 2:
//  you make OR, it produces 3 which is not part of enum!
// TODO(mbkkt) Remove all usage, then remove it

#define ENABLE_BITMASK_ENUM(x)                                              \
  [[maybe_unused]] inline constexpr x operator&(x lhs, x rhs) noexcept {    \
    return irs::EnumBitwiseAnd(lhs, rhs);                                   \
  }                                                                         \
  [[maybe_unused]] inline constexpr x& operator&=(x& lhs, x rhs) noexcept { \
    return lhs = irs::EnumBitwiseAnd(lhs, rhs);                             \
  }                                                                         \
  [[maybe_unused]] inline constexpr x operator|(x lhs, x rhs) noexcept {    \
    return irs::EnumBitwiseOr(lhs, rhs);                                    \
  }                                                                         \
  [[maybe_unused]] inline constexpr x& operator|=(x& lhs, x rhs) noexcept { \
    return lhs = irs::EnumBitwiseOr(lhs, rhs);                              \
  }                                                                         \
  [[maybe_unused]] inline constexpr x operator^(x lhs, x rhs) noexcept {    \
    return irs::EnumBitwiseXor(lhs, rhs);                                   \
  }                                                                         \
  [[maybe_unused]] inline constexpr x& operator^=(x& lhs, x rhs) noexcept { \
    return lhs = irs::EnumBitwiseXor(lhs, rhs);                             \
  }                                                                         \
  [[maybe_unused]] inline constexpr x operator~(x v) noexcept {             \
    return irs::EnumBitwiseNot(v);                                          \
  }
