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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <type_traits>
#include <utility>

#include "iresearch/utils/bits/count_zeros.hpp"
#ifdef __AVX2__
#include <immintrin.h>
#endif
#if defined(__aarch64__)
#include <arm_sve.h>
#endif

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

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

IRS_FORCE_INLINE constexpr uint64_t HeadMask(uint32_t begin) noexcept {
  return ~uint64_t{0} << (begin % BitsRequired<uint64_t>());
}

IRS_FORCE_INLINE constexpr uint64_t TailMask(uint32_t end) noexcept {
  return ~uint64_t{0} >> ((~end + 1) % BitsRequired<uint64_t>());
}

template<typename Visit>
IRS_FORCE_INLINE void ForEachSetBit(uint64_t word, Visit&& visit) {
  for (; word != 0; word = PopBit(word)) {
    visit(static_cast<uint32_t>(std::countr_zero(word)));
  }
}

inline IRS_FORCE_INLINE uint64_t CompressBits(uint64_t bits,
                                              uint64_t mask) noexcept {
#ifdef __BMI2__
  return _pext_u64(bits, mask);
#else
  uint64_t packed = 0;
  ForEachSetBit(bits & mask, [&](uint32_t bit) {
    packed |= uint64_t{1} << std::popcount(mask & ((uint64_t{1} << bit) - 1));
  });
  return packed;
#endif
}

inline constexpr size_t kHarleySealWords = 256;

#ifdef __AVX2__
inline bool HasRoaringAvx512() noexcept {
  return gCpuFeatures.avx512_vbmi2 && gCpuFeatures.avx512_vpopcntdq &&
         gCpuFeatures.avx512_bitalg;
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
  const uint64_t* IRS_RESTRICT words, uint32_t begin, uint32_t end) noexcept {
  constexpr auto kBits = BitsRequired<uint64_t>();
  SDB_ASSERT(begin < end);
  const auto first = begin / kBits;
  const auto last = (end - 1) / kBits;
  if (first == last) {
    return std::popcount(words[first] & HeadMask(begin) & TailMask(end));
  }
  return std::popcount(words[first] & HeadMask(begin)) +
         CountBits(words + first + 1, last - first - 1) +
         std::popcount(words[last] & TailMask(end));
}

inline IRS_FORCE_INLINE uint32_t
NextSetBit(const UnalignedWord* IRS_RESTRICT words, uint32_t from,
           uint32_t count) noexcept {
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
  return w * kBits + std::countr_zero(bits);
}

template<typename Word, typename Apply>
IRS_FORCE_INLINE void ApplyShifted(Word* IRS_RESTRICT dst, uint32_t begin,
                                   const UnalignedWord* IRS_RESTRICT src,
                                   uint32_t words, Apply&& apply) noexcept {
  constexpr auto kBits = BitsRequired<uint64_t>();
  SDB_ASSERT(words != 0);
  dst += begin / kBits;
  const auto shift = begin % kBits;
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

inline IRS_FORCE_INLINE void OrBlock(uint64_t* IRS_RESTRICT dst, uint32_t begin,
                                     const UnalignedWord* IRS_RESTRICT src,
                                     uint32_t words) noexcept {
  ApplyShifted(dst, begin, src, words,
               [](uint64_t& word, uint64_t bits)
                 IRS_FORCE_INLINE { word |= bits; });
}

inline IRS_FORCE_INLINE void ClearBlock(uint64_t* IRS_RESTRICT dst,
                                        uint32_t begin,
                                        const UnalignedWord* IRS_RESTRICT src,
                                        uint32_t words) noexcept {
  ApplyShifted(dst, begin, src, words,
               [](uint64_t& word, uint64_t bits)
                 IRS_FORCE_INLINE { word &= ~bits; });
}

inline IRS_FORCE_INLINE uint64_t
CountBlock(const uint64_t* IRS_RESTRICT dst, uint32_t begin,
           const UnalignedWord* IRS_RESTRICT src, uint32_t words) noexcept {
  uint64_t total = 0;
  ApplyShifted(dst, begin, src, words,
               [&](uint64_t word, uint64_t bits)
                 IRS_FORCE_INLINE { total += std::popcount(word & bits); });
  return total;
}

template<typename T>
IRS_FORCE_INLINE uint32_t CompressStore(T* IRS_RESTRICT out,
                                        simd::Vec<T, 8> lanes,
                                        uint32_t mask) noexcept {
  static_assert(sizeof(T) == sizeof(uint32_t));
  SDB_ASSERT(mask < 256);
  simd::Store(
    out,
    simd::Permute(
      lanes, __builtin_convertvector(
               simd::Load<simd::U8x8>(duckdb::SET_BIT_POSITIONS[mask].data()),
               simd::U32x8)));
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
  CompressStore(reinterpret_cast<uint32_t*>(out),
                std::bit_cast<simd::U32x8>(lanes), kLanePairMasks[mask]);
  return static_cast<uint32_t>(std::popcount(mask));
}

IRS_FORCE_INLINE inline uint32_t CompressStore(uint8_t* IRS_RESTRICT out,
                                               simd::U8x16 bytes,
                                               uint32_t mask) noexcept {
  SDB_ASSERT(mask < 65536);
  const auto half = [&](uint32_t bits, uint8_t offset,
                        uint8_t* to) IRS_FORCE_INLINE {
    const auto positions =
      simd::Load<simd::U8x8>(duckdb::SET_BIT_POSITIONS[bits].data()) + offset;
    const auto kept = simd::Lookup16(
      bytes, __builtin_shufflevector(positions, positions, 0, 1, 2, 3, 4, 5, 6,
                                     7, 0, 1, 2, 3, 4, 5, 6, 7));
    simd::Store(to,
                __builtin_shufflevector(kept, kept, 0, 1, 2, 3, 4, 5, 6, 7));
    return static_cast<uint32_t>(std::popcount(bits));
  };
  const uint32_t low = half(mask & 0xFF, 0, out);
  return low + half(mask >> 8, 8, out + low);
}

#if defined(__aarch64__)
template<typename T, typename V>
IRS_TARGET_SVE IRS_FORCE_INLINE uint64_t CompressStore(T* IRS_RESTRICT out,
                                                       V lanes,
                                                       svbool_t keep) noexcept {
  static_assert(sizeof(T) == sizeof(uint32_t));
  const uint64_t kept = svcntp_b32(svptrue_b32(), keep);
  svst1(svwhilelt_b32(uint64_t{0}, kept), out, svcompact(keep, lanes));
  return kept;
}
#endif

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
IRS_FORCE_INLINE T* MaterializeSparse(std::type_identity_t<T> base,
                                      uint64_t word,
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
IRS_FORCE_INLINE T* MaterializeBits(std::type_identity_t<T> base, uint64_t word,
                                    T* IRS_RESTRICT out) noexcept {
  static_assert(sizeof(T) == sizeof(uint16_t) || sizeof(T) == sizeof(uint32_t));
  using Lanes = simd::Vec<T, 8>;
  const auto prefix = BytePrefixes(word);
  for (uint32_t b = 0; b != sizeof(word); ++b) {
    const auto mask = static_cast<uint8_t>(word >> (b * 8));
    const auto positions = __builtin_convertvector(
      simd::Load<simd::U8x8>(duckdb::SET_BIT_POSITIONS[mask].data()), Lanes);
    simd::Store(out + ((prefix >> (b * 8)) & 0xFF),
                positions + static_cast<T>(base + b * 8));
  }
  return out + std::popcount(word);
}

#if defined(__x86_64__)
template<typename T>
IRS_FORCE_INLINE T* MaterializeBytes(std::type_identity_t<T> base,
                                     uint64_t word,
                                     T* IRS_RESTRICT out) noexcept {
  static_assert(sizeof(T) == sizeof(uint32_t));
  for (uint32_t b = 0; b != sizeof(word); ++b) {
    const auto mask = static_cast<uint8_t>(word >> (b * 8));
    simd::Store(
      out, __builtin_convertvector(
             simd::Load<simd::U8x8>(duckdb::SET_BIT_POSITIONS[mask].data()),
             simd::Vec<T, 8>) +
             static_cast<T>(base + b * 8));
    out += std::popcount(mask);
  }
  return out;
}
#endif

IRS_FORCE_INLINE constexpr uint64_t LowBits(size_t count) noexcept {
  return count < BitsRequired<uint64_t>() ? (uint64_t{1} << count) - 1
                                          : ~uint64_t{0};
}

inline IRS_FORCE_INLINE uint64_t
LiveWordMask(const uint64_t* IRS_RESTRICT words, size_t count) noexcept {
  SDB_ASSERT(count <= BitsRequired<uint64_t>());
  uint64_t live = 0;
  for (size_t w = 0; w != count; ++w) {
    live |= uint64_t{words[w] != 0} << w;
  }
  return live;
}

inline constexpr size_t kMaterializeRoom = 32;

#ifdef __AVX2__
IRS_TARGET_AVX512_VBMI2 inline uint16_t* MaterializeCompressHalves(
  uint16_t base, const uint64_t* IRS_RESTRICT words, size_t count,
  uint16_t* IRS_RESTRICT out) noexcept {
  alignas(64) static constexpr auto kLanes = [] {
    std::array<uint16_t, 32> lanes;
    std::iota(lanes.begin(), lanes.end(), uint16_t{0});
    return lanes;
  }();
  const auto step = _mm512_set1_epi16(static_cast<short>(kLanes.size()));
  auto at = _mm512_add_epi16(_mm512_load_si512(kLanes.data()),
                             _mm512_set1_epi16(static_cast<short>(base)));
  for (size_t w = 0; w != count; ++w) {
    for (uint32_t half = 0; half != 2; ++half) {
      const auto mask = static_cast<uint32_t>(words[w] >> 32 * half);
      _mm512_storeu_si512(out, _mm512_maskz_compress_epi16(mask, at));
      out += std::popcount(mask);
      at = _mm512_add_epi16(at, step);
    }
  }
  return out;
}
#endif

template<typename T>
IRS_FORCE_INLINE T* MaterializeWords(std::type_identity_t<T> base,
                                     const uint64_t* IRS_RESTRICT words,
                                     size_t count,
                                     T* IRS_RESTRICT out) noexcept {
#ifdef __AVX2__
  if constexpr (sizeof(T) == sizeof(uint16_t)) {
    if (HasAvx512Vbmi2()) {
      return MaterializeCompressHalves(base, words, count, out);
    }
  }
#endif
  for (auto held = LiveWordMask(words, count); held != 0; held = PopBit(held)) {
    const auto w = static_cast<size_t>(std::countr_zero(held));
    const auto word = words[w];
    const auto at = static_cast<T>(base + w * BitsRequired<uint64_t>());
    out = static_cast<uint32_t>(std::popcount(word)) > kSparseWordBits
            ? MaterializeBits(at, word, out)
            : MaterializeSparse(at, word, out);
  }
  return out;
}

IRS_FORCE_INLINE inline uint64_t DepositBits(uint64_t bits,
                                             uint64_t places) noexcept {
#if defined(__BMI2__)
  return _pdep_u64(bits, places);
#else
  uint64_t out = 0;
  for (; places != 0; places = PopBit(places), bits >>= 1) {
    out |= (bits & 1) << std::countr_zero(places);
  }
  return out;
#endif
}

template<typename T>
IRS_FORCE_INLINE T* MaterializeWord(std::type_identity_t<T> offset,
                                    uint64_t word, T* IRS_RESTRICT out) {
  static_assert(sizeof(T) == sizeof(uint32_t));
  if (word == 0) {
    return out;
  }
  out = MaterializeBits(offset, word, out);
  simd::Store(out, simd::Vec<T, 8>{} + offset);
  return out;
}

#ifdef __AVX2__
inline IRS_FORCE_INLINE IRS_TARGET_AVX512 __m512i OpaqueZero() noexcept {
  __m512i zero = _mm512_setzero_si512();
  asm("" : "+v"(zero));
  return zero;
}
#endif

template<typename T>
IRS_FORCE_INLINE IRS_TARGET_AVX512 T* MaterializeWord16(
  std::type_identity_t<T> offset, uint64_t word, T* out) noexcept {
  static_assert(sizeof(T) == sizeof(uint32_t));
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
inline IRS_FORCE_INLINE IRS_TARGET_AVX512 uint64_t
LiveWordMask512(const uint64_t* IRS_RESTRICT words, size_t count) noexcept {
  SDB_ASSERT(count <= BitsRequired<uint64_t>());
  uint64_t live = 0;
  size_t w = 0;
  for (; w + 8 <= count; w += 8) {
    const auto lanes = _mm512_loadu_si512(words + w);
    live |= uint64_t{_mm512_test_epi64_mask(lanes, lanes)} << w;
  }
  for (; w != count; ++w) {
    live |= uint64_t{words[w] != 0} << w;
  }
  return live;
}

template<bool Clear, typename T>
IRS_TARGET_AVX512 T* MaterializeCompressWords(
  std::type_identity_t<T> base, RangeWord<Clear>* IRS_RESTRICT words,
  size_t count, T* IRS_RESTRICT out) noexcept {
  constexpr uint32_t kBits = BitsRequired<uint64_t>();
  const auto emit = [&](uint32_t w) IRS_TARGET_AVX512 IRS_FORCE_INLINE {
    const auto word = words[w];
    if constexpr (Clear) {
      words[w] = 0;
    }
    out = MaterializeWord16(base + w * kBits, word, out);
  };
  for (size_t at = 0; at < count; at += kBits) {
    const auto n = std::min<size_t>(count - at, kBits);
    const auto live = LiveWordMask512(words + at, n);
    if (live == LowBits(n)) {
      for (size_t w = at; w != at + n; ++w) {
        emit(w);
      }
      continue;
    }
    for (auto held = live; held != 0; held = PopBit(held)) {
      emit(at + std::countr_zero(held));
    }
  }
  return out;
}
#endif

template<bool Clear = false, typename T>
IRS_FORCE_INLINE T* MaterializeRange(std::type_identity_t<T> offset,
                                     RangeWord<Clear>* IRS_RESTRICT words,
                                     size_t count,
                                     T* IRS_RESTRICT out) noexcept {
  static_assert(sizeof(T) == sizeof(uint32_t));
#ifdef __AVX2__
  if (HasAvx512()) {
    out = MaterializeCompressWords<Clear>(offset, words, count, out);
  } else
#endif
  {
    constexpr uint32_t kBits = BitsRequired<uint64_t>();
    const auto emit = [&](uint32_t w) IRS_FORCE_INLINE {
      const auto word = words[w];
      if constexpr (Clear) {
        words[w] = 0;
      }
      const T base = offset + w * kBits;
#if defined(__x86_64__)
      out = MaterializeBytes(Opaque(base), word, out);
#else
      out = MaterializeBits(Opaque(base), word, out);
#endif
    };
    for (size_t at = 0; at < count; at += kBits) {
      const auto n = std::min<size_t>(count - at, kBits);
      const auto live = LiveWordMask(words + at, n);
      if (live == LowBits(n)) {
        for (size_t w = at; w != at + n; ++w) {
          emit(w);
        }
        continue;
      }
      for (auto held = live; held != 0; held = PopBit(held)) {
        emit(at + std::countr_zero(held));
      }
    }
  }
  simd::Store(out, simd::Vec<T, 8>{} + offset);
  return out;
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
constexpr T EnumBitwiseOr(T lhs, T rhs) noexcept {
  return EnumBitwiseTraits<T>::Or(lhs, rhs);
}

template<typename T>
constexpr T EnumBitwiseXor(T lhs, T rhs) noexcept {
  return EnumBitwiseTraits<T>::Xor(lhs, rhs);
}

template<typename T>
constexpr T EnumBitwiseAnd(T lhs, T rhs) noexcept {
  return EnumBitwiseTraits<T>::And(lhs, rhs);
}

template<typename T>
constexpr T EnumBitwiseNot(T v) noexcept {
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
