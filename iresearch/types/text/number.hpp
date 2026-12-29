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

#include <absl/base/internal/endian.h>

#include <bit>
#include <cstring>
#include <span>
#include <type_traits>
#include <vector>

#include "fmt/format.h"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

#if defined(__x86_64__)
#include <immintrin.h>
#define DUCKDB_AVX512_FEATURES                                                 \
  "avx512f,avx512bw,avx512dq,avx512vl,avx512vbmi2,avx512vpopcntdq,vpclmulqdq," \
  "pclmul,bmi,bmi2,lzcnt,popcnt"
#define DUCKDB_AVX512_TARGET __attribute__((target(DUCKDB_AVX512_FEATURES)))
#define DUCKDB_PRAGMA(...) _Pragma(#__VA_ARGS__)
#define DUCKDB_EXPAND_PRAGMA(...) DUCKDB_PRAGMA(__VA_ARGS__)
#if defined(__clang__)
#define DUCKDB_AVX512_REGION_BEGIN \
  DUCKDB_EXPAND_PRAGMA(            \
    clang attribute push(DUCKDB_AVX512_TARGET, apply_to = function))
#define DUCKDB_AVX512_REGION_END _Pragma("clang attribute pop")
#else
#define DUCKDB_AVX512_REGION_BEGIN \
  _Pragma("GCC push_options")      \
    DUCKDB_EXPAND_PRAGMA(GCC target(DUCKDB_AVX512_FEATURES))
#define DUCKDB_AVX512_REGION_END _Pragma("GCC pop_options")
#endif
#endif

#if defined(__clang__) && defined(__AVX2__)
#define DUCKDB_NUMBER_TEXT_SIMD 1
#elif defined(__clang__) && defined(__aarch64__) && defined(__ARM_NEON) && \
  defined(ABSL_IS_LITTLE_ENDIAN)
#include <arm_neon.h>
#define DUCKDB_NUMBER_TEXT_SIMD 1
#else
#define DUCKDB_NUMBER_TEXT_SIMD 0
#endif

namespace duckdb {
namespace number_text_digits {

struct DigitCountByLeadingZeros {
  uint8_t digits[65];
  uint64_t largest[65];
};

constexpr DigitCountByLeadingZeros MakeDigitCountByLeadingZeros() {
  DigitCountByLeadingZeros result{};
  for (int zeros = 0; zeros <= 64; zeros++) {
    const uint64_t smallest = zeros == 64 ? 0 : uint64_t(1) << (63 - zeros);
    uint8_t digits = 1;
    uint64_t power = 10;
    while (digits < 20 && power <= smallest) {
      digits++;
      power *= 10;
    }
    result.digits[zeros] = digits;
    result.largest[zeros] = digits == 20 ? UINT64_MAX : power - 1;
  }
  return result;
}

constexpr DigitCountByLeadingZeros DIGIT_COUNT = MakeDigitCountByLeadingZeros();

inline uint32_t DigitCount(uint64_t value) {
  const auto zeros = std::countl_zero(value);
  return DIGIT_COUNT.digits[zeros] +
         static_cast<uint32_t>(value > DIGIT_COUNT.largest[zeros]);
}

typedef uint8_t Text16 __attribute__((vector_size(16)));

inline uint64_t EightDigitsText(uint64_t value) {
  uint64_t y = value + ((uint64_t(1) << 32) - 10000) *
                         ((value * uint64_t(109951163)) >> 40);
  y += ((uint64_t(1) << 16) - 100) * (((y * 5243) >> 19) & 0x7f0000007full);
  y += ((uint64_t(1) << 8) - 10) * (((y * 103) >> 10) & 0xf000f000f000full);
  return absl::big_endian::FromHost64(y) | 0x3030303030303030ull;
}

struct WidePowers {
  unsigned __int128 value[39];
};

constexpr WidePowers MakeWidePowers() {
  WidePowers powers{};
  unsigned __int128 power = 1;
  for (int i = 0; i < 39; i++) {
    powers.value[i] = power;
    power *= 10;
  }
  return powers;
}

constexpr WidePowers WIDE_POWERS = MakeWidePowers();

inline Text16 SixteenDigitsText(uint64_t high, uint64_t low) {
  const uint64_t halves[2] = {EightDigitsText(high), EightDigitsText(low)};
  Text16 text;
  memcpy(&text, halves, 16);
  return text;
}

inline int SignificantDigits(Text16 text) {
  const auto* bytes = reinterpret_cast<const uint8_t*>(&text);
  const auto high =
    absl::little_endian::Load64(bytes + 8) ^ 0x3030303030303030ull;
  const auto low = absl::little_endian::Load64(bytes) ^ 0x3030303030303030ull;
  return high != 0 ? 16 - std::countl_zero(high) / 8
                   : 8 - std::countl_zero(low) / 8;
}

}  // namespace number_text_digits

#if defined(__x86_64__)

namespace number_text_ifma {

using number_text_digits::DigitCount;

static constexpr uint64_t FRACTION_ONE = uint64_t(1) << 52;
static constexpr uint64_t BELOW_17_DIGITS = 10000000000000000;

IRS_TARGET_AVX512_IFMA inline __m512i EightDigits(uint64_t value) {
  const __m512i scale = _mm512_setr_epi64(
    FRACTION_ONE / 100000000, FRACTION_ONE / 10000000, FRACTION_ONE / 1000000,
    FRACTION_ONE / 100000, FRACTION_ONE / 10000, FRACTION_ONE / 1000,
    FRACTION_ONE / 100, FRACTION_ONE / 10);
  const __m512i fraction = _mm512_madd52lo_epu64(
    scale, _mm512_set1_epi64(static_cast<int64_t>(value)), scale);
  return _mm512_madd52hi_epu64(_mm512_set1_epi64('0'), fraction,
                               _mm512_set1_epi64(10));
}

IRS_TARGET_AVX512_IFMA inline __m128i SixteenDigits(uint64_t high,
                                                    uint64_t low) {
  return _mm_unpacklo_epi64(_mm512_cvtepi64_epi8(EightDigits(high)),
                            _mm512_cvtepi64_epi8(EightDigits(low)));
}

IRS_TARGET_AVX512_IFMA inline __m128i SixteenDigits(uint64_t value) {
  return _mm_unpacklo_epi64(
    _mm512_cvtepi64_epi8(EightDigits(value / 100000000)),
    _mm512_cvtepi64_epi8(EightDigits(value % 100000000)));
}

IRS_TARGET_AVX512_IFMA inline char* StoreUpToEight(char* out, uint64_t value) {
  const uint32_t count = DigitCount(value);
  _mm_mask_storeu_epi8(out + count - 8,
                       static_cast<__mmask16>((0xFF00u >> count) & 0xFFu),
                       _mm512_cvtepi64_epi8(EightDigits(value)));
  return out + count;
}

IRS_TARGET_AVX512_IFMA inline char* StoreUpToSixteen(char* out,
                                                     uint64_t value) {
  const uint32_t count = DigitCount(value);
  _mm_mask_storeu_epi8(out + count - 16,
                       static_cast<__mmask16>(0xFFFF0000u >> count),
                       SixteenDigits(value));
  return out + count;
}

IRS_TARGET_AVX512_IFMA inline char* StoreAboveSixteen(char* out,
                                                      uint64_t value) {
  out = StoreUpToEight(out, value / BELOW_17_DIGITS);
  _mm_storeu_si128(reinterpret_cast<__m128i*>(out),
                   SixteenDigits(value % BELOW_17_DIGITS));
  return out + 16;
}

}  // namespace number_text_ifma
#endif

#if DUCKDB_NUMBER_TEXT_SIMD

namespace number_text_simd {

typedef uint64_t u64x2 __attribute__((vector_size(16)));
typedef uint32_t u32x4 __attribute__((vector_size(16)));
typedef uint16_t u16x8 __attribute__((vector_size(16)));
typedef number_text_digits::Text16 u8x16;

static constexpr uint64_t MUL_1E8 = 0xabcc77118461cefdull;
static constexpr uint64_t MUL_1E8_57 = 1441151881ull;
static constexpr uint64_t BELOW_17_DIGITS = 10000000000000000ull;

inline uint32_t Bcd4(uint32_t n) {
  const uint32_t div100 = (n * 10486) >> 20;
  const uint32_t hundreds = ((n - 100 * div100) << 16) + div100;
  const uint32_t tens = ((hundreds * 103) >> 10) & ((0xFu << 16) | 0xFu);
  return tens + ((hundreds - 10 * tens) << 8);
}

inline uint32_t TopLength(uint32_t top) {
  return static_cast<uint32_t>(std::popcount(
    (uint64_t(top) * 0x0001000100010001ull + 0x7FFF7C187F9C7FF6ull) &
    0x8000800080008000ull));
}

inline char* WriteBelow1e4(uint32_t n, char* out) {
  if (n < 100) {
    if (n < 10) {
      *out = static_cast<char>('0' + n);
      return out + 1;
    }
    const uint32_t t = (n * 103) >> 10;
    const auto two = static_cast<uint16_t>(0x3030 + t + ((n - 10 * t) << 8));
    memcpy(out, &two, 2);
    return out + 2;
  }
  uint32_t b = Bcd4(n) + 0x30303030u;
  if (n < 1000) {
    b >>= 8;
    memcpy(out, &b, 4);
    return out + 3;
  }
  memcpy(out, &b, 4);
  return out + 4;
}

struct Grid {
  uint32_t head;
  uint32_t top;
  uint64_t fa;
  uint64_t fb;
};

inline Grid Below1e16(uint64_t v) {
  const unsigned __int128 p1 = static_cast<unsigned __int128>(v) * MUL_1E8;
  const auto q = static_cast<uint32_t>(static_cast<uint64_t>(p1 >> 90));
  return {q, 0, ((uint64_t(q) * MUL_1E8_57) >> 25) + 1,
          static_cast<uint64_t>(p1 >> 58) + 1};
}

inline Grid Full(uint64_t v) {
  const unsigned __int128 p1 = static_cast<unsigned __int128>(v) * MUL_1E8;
  const auto q = static_cast<uint64_t>(p1 >> 90);
  const unsigned __int128 p2 = static_cast<unsigned __int128>(q) * MUL_1E8;
  return {static_cast<uint32_t>(q),
          static_cast<uint32_t>(static_cast<uint64_t>(p2 >> 90)),
          static_cast<uint64_t>(p2 >> 58) + 1,
          static_cast<uint64_t>(p1 >> 58) + 1};
}

inline u32x4 Groups(uint64_t fa, uint64_t fb) {
  const u64x2 low = {0xFFFFFFFFull, 0xFFFFFFFFull};
  const u64x2 s1 = (u64x2{fa, fb} & low) * 10000;
  const u64x2 s2 = (s1 & low) * 10000;
  return __builtin_shufflevector((u32x4)s1, (u32x4)s2, 1, 5, 3, 7);
}

struct TopAndSixteen {
  uint32_t top;
  u8x16 low;
};

#if defined(__AVX2__)
struct BcdConstants {
  alignas(16) uint64_t neg10k[2];
  alignas(16) uint64_t div10k[2];
  alignas(16) uint32_t neg100[4];
  alignas(16) uint32_t div100[4];
  alignas(16) uint16_t neg10[8];
  alignas(16) uint16_t div10[8];
  alignas(16) uint8_t reverse[16];
};

alignas(64) inline constexpr BcdConstants BCD_CONSTANTS = {
  {(uint64_t(1) << 32) - 10000, (uint64_t(1) << 32) - 10000},
  {109951163, 109951163},
  {(1 << 16) - 100, (1 << 16) - 100, (1 << 16) - 100, (1 << 16) - 100},
  {5243, 5243, 5243, 5243},
  {(1 << 8) - 10, (1 << 8) - 10, (1 << 8) - 10, (1 << 8) - 10, (1 << 8) - 10,
   (1 << 8) - 10, (1 << 8) - 10, (1 << 8) - 10},
  {6554, 6554, 6554, 6554, 6554, 6554, 6554, 6554},
  {7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8}};

inline __m128i LoadConstant(const void* constant) {
  return _mm_load_si128(static_cast<const __m128i*>(constant));
}

inline const BcdConstants* ConstantsInMemory() {
  const BcdConstants* constants = &BCD_CONSTANTS;
  __asm__("" : "+r"(constants));
  return constants;
}

inline u8x16 SixteenBcd(uint64_t high, uint64_t low, const BcdConstants* c) {
  const __m128i x =
    _mm_set_epi64x(static_cast<int64_t>(low), static_cast<int64_t>(high));
  const __m128i y = _mm_add_epi64(
    x, _mm_mul_epu32(
         LoadConstant(c->neg10k),
         _mm_srli_epi64(_mm_mul_epu32(x, LoadConstant(c->div10k)), 40)));
  const __m128i z = _mm_add_epi32(
    y, _mm_mullo_epi32(
         LoadConstant(c->neg100),
         _mm_srli_epi32(_mm_mulhi_epu16(y, LoadConstant(c->div100)), 3)));
  const __m128i bcd = _mm_add_epi16(
    z, _mm_mullo_epi16(LoadConstant(c->neg10),
                       _mm_mulhi_epu16(z, LoadConstant(c->div10))));
  return u8x16(_mm_shuffle_epi8(bcd, LoadConstant(c->reverse)));
}

inline u8x16 SixteenDigits(uint64_t high, uint64_t low) {
  return u8x16(_mm_or_si128(__m128i(SixteenBcd(high, low, ConstantsInMemory())),
                            _mm_set1_epi8('0')));
}

inline u8x16 SixteenDigits(uint64_t high, uint64_t low, int& significant) {
  const __m128i bcd = __m128i(SixteenBcd(high, low, &BCD_CONSTANTS));
  const auto nonzero = static_cast<uint32_t>(
    _mm_movemask_epi8(_mm_cmpgt_epi8(bcd, _mm_setzero_si128())));
  significant = 32 - std::countl_zero(nonzero);
  return u8x16(_mm_or_si128(bcd, _mm_set1_epi8('0')));
}

inline u8x16 SixteenDigits(uint64_t value) {
  const auto high = static_cast<uint64_t>(
    (static_cast<unsigned __int128>(value) * MUL_1E8) >> 90);
  return SixteenDigits(high, value - high * 100000000);
}

inline TopAndSixteen AboveSixteen(uint64_t v) {
  const auto eights =
    static_cast<uint64_t>((static_cast<unsigned __int128>(v) * MUL_1E8) >> 90);
  const auto top = static_cast<uint64_t>(
    (static_cast<unsigned __int128>(eights) * MUL_1E8) >> 90);
  return {static_cast<uint32_t>(top),
          SixteenDigits(eights - top * 100000000, v - eights * 100000000)};
}
#else
inline u8x16 Ascii(u32x4 groups) {
  const u32x4 hundreds = (groups * 5243) >> 19;
  const u16x8 pairs =
    (u16x8)((groups << 16) + hundreds * uint32_t(1 - 100 * 65536));
  const u16x8 tens = (pairs * 103) >> 10;
  return (u8x16)((pairs << 8) + tens * uint16_t(1 - 2560) + uint16_t(0x3030));
}

inline u8x16 Digits16(uint64_t fa, uint64_t fb) {
  return Ascii(Groups(fa, fb));
}

inline u8x16 SixteenDigits(uint64_t high, uint64_t low) {
  return Digits16(((high * MUL_1E8_57) >> 25) + 1,
                  ((low * MUL_1E8_57) >> 25) + 1);
}

inline u8x16 SixteenDigits(uint64_t high, uint64_t low, int& significant) {
  const u8x16 text = SixteenDigits(high, low);
  significant = number_text_digits::SignificantDigits(text);
  return text;
}

inline u8x16 SixteenDigits(uint64_t value) {
  const Grid g = Below1e16(value);
  return Digits16(g.fa, g.fb);
}

inline TopAndSixteen AboveSixteen(uint64_t v) {
  const Grid g = Full(v);
  return {g.top, Digits16(g.fa, g.fb)};
}
#endif

template<int L>
inline char* Put(u8x16 a, char* out) {
  constexpr int S = 16 - L;
  const u8x16 r = __builtin_shufflevector(
    a, a, (S + 0) & 15, (S + 1) & 15, (S + 2) & 15, (S + 3) & 15, (S + 4) & 15,
    (S + 5) & 15, (S + 6) & 15, (S + 7) & 15, (S + 8) & 15, (S + 9) & 15,
    (S + 10) & 15, (S + 11) & 15, (S + 12) & 15, (S + 13) & 15, (S + 14) & 15,
    (S + 15) & 15);
  memcpy(out, &r, 16);
  return out + L;
}

#if defined(__AVX2__)
inline uint32_t LengthMinusOne(uint32_t n) {
  const __m256i m = _mm256_cmpgt_epi32(
    _mm256_set1_epi32(static_cast<int>(n)),
    _mm256_setr_epi32(9, 99, 999, 9999, 99999, 999999, 9999999, 0x7FFFFFFF));
  return static_cast<uint32_t>(std::popcount(
    static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(m)))));
}

inline void StoreShifted(char* out, u8x16 a, uint32_t lz) {
  const __m128i index = _mm_add_epi8(
    _mm_setr_epi8(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15),
    _mm_set1_epi8(static_cast<char>(lz)));
  _mm_storeu_si128(reinterpret_cast<__m128i*>(out),
                   _mm_shuffle_epi8(__m128i(a), index));
}

inline char* Above1e16(uint64_t v, char* out) {
  const Grid g = Full(v);
  const u32x4 low = Groups(g.fa, g.fb);
  const __m256i y =
    _mm256_inserti128_si256(_mm256_castsi128_si256(__m128i(low)),
                            _mm_cvtsi32_si128(static_cast<int>(g.top)), 1);
  const __m256i h =
    _mm256_srli_epi16(_mm256_mulhi_epu16(y, _mm256_set1_epi16(5243)), 3);
  const __m256i w =
    _mm256_add_epi32(_mm256_slli_epi32(y, 16),
                     _mm256_mullo_epi32(h, _mm256_set1_epi32(1 - 100 * 65536)));
  const __m256i t = _mm256_mulhi_epu16(w, _mm256_set1_epi16(6554));
  const __m256i d = _mm256_add_epi16(
    _mm256_add_epi16(_mm256_slli_epi16(w, 8), _mm256_set1_epi8('0')),
    _mm256_mullo_epi16(t, _mm256_set1_epi16(1 - 2560)));
  const uint32_t length = TopLength(g.top);
  uint64_t top =
    static_cast<uint32_t>(_mm_cvtsi128_si32(_mm256_extracti128_si256(d, 1)));
  top >>= 32 - 8 * length;
  memcpy(out, &top, 4);
  _mm_storeu_si128(reinterpret_cast<__m128i*>(out + length),
                   _mm256_castsi256_si128(d));
  return out + length + 16;
}
#else
inline uint32_t LengthMinusOne(uint32_t n) {
  const u32x4 a = {9, 99, 999, 9999};
  const u32x4 b = {99999, 999999, 9999999, 0xFFFFFFFFu};
  const u32x4 x = {n, n, n, n};
  return 0u - vaddvq_u32(uint32x4_t((x > a) + (x > b)));
}

inline void StoreShifted(char* out, u8x16 a, uint32_t lz) {
  const u8x16 iota = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
  vst1q_u8(reinterpret_cast<uint8_t*>(out),
           vqtbl1q_u8(uint8x16_t(a), uint8x16_t(iota + uint8_t(lz))));
}

inline char* Above1e16(uint64_t v, char* out) {
  const TopAndSixteen parts = AboveSixteen(v);
  const uint32_t length = TopLength(parts.top);
  uint64_t top = Bcd4(parts.top) + 0x30303030u;
  top >>= 32 - 8 * length;
  memcpy(out, &top, 4);
  memcpy(out + length, &parts.low, 16);
  return out + length + 16;
}
#endif

inline char* MixedBelow1e16(uint64_t v, char* out) {
  const uint32_t head = Below1e16(v).head;
  const uint32_t lz =
    (head ? 7 : 15) - LengthMinusOne(head ? head : static_cast<uint32_t>(v));
  StoreShifted(out, SixteenDigits(v), lz);
  return out + 16 - lz;
}

inline char* TreeBelow1e16(uint64_t v, char* out) {
  const u8x16 a = SixteenDigits(v);
  if (v < 100000000) {
    if (v < 1000000) {
      return v < 100000 ? Put<5>(a, out) : Put<6>(a, out);
    }
    return v < 10000000 ? Put<7>(a, out) : Put<8>(a, out);
  }
  if (v < 1000000000000ull) {
    if (v < 10000000000ull) {
      return v < 1000000000ull ? Put<9>(a, out) : Put<10>(a, out);
    }
    return v < 100000000000ull ? Put<11>(a, out) : Put<12>(a, out);
  }
  if (v < 100000000000000ull) {
    return v < 10000000000000ull ? Put<13>(a, out) : Put<14>(a, out);
  }
  return v < 1000000000000000ull ? Put<15>(a, out) : Put<16>(a, out);
}

inline void CopyShort(char* out, uint32_t text, uint32_t length) {
  if (length >= 2) {
    const auto head = static_cast<uint16_t>(text);
    const auto tail = static_cast<uint16_t>(text >> (8 * (length - 2)));
    memcpy(out, &head, 2);
    memcpy(out + length - 2, &tail, 2);
    return;
  }
  *out = static_cast<char>(text);
}

inline char* WriteExact(uint64_t value, uint32_t digits, char* out) {
  char* end = out + digits;
  if (value < 10000) {
    CopyShort(
      out,
      (Bcd4(static_cast<uint32_t>(value)) + 0x30303030u) >> (8 * (4 - digits)),
      digits);
    return end;
  }
  if (value < BELOW_17_DIGITS) {
    const u8x16 text = SixteenDigits(value);
    char block[16];
    memcpy(block, &text, 16);
    if (digits >= 8) {
      memcpy(out, block + 16 - digits, 8);
      memcpy(end - 8, block + 8, 8);
    } else {
      memcpy(out, block + 16 - digits, 4);
      memcpy(end - 4, block + 12, 4);
    }
    return end;
  }
  const TopAndSixteen parts = AboveSixteen(value);
  const uint32_t top_length = digits - 16;
  CopyShort(out, (Bcd4(parts.top) + 0x30303030u) >> (8 * (4 - top_length)),
            top_length);
  memcpy(out + top_length, &parts.low, 16);
  return end;
}

}  // namespace number_text_simd
#endif

struct NumberText {
  static constexpr idx_t SLACK = 64;
  static constexpr idx_t SHAPE_SAMPLE = 64;
  static constexpr uint64_t POW10[20] = {1ULL,
                                         10ULL,
                                         100ULL,
                                         1000ULL,
                                         10000ULL,
                                         100000ULL,
                                         1000000ULL,
                                         10000000ULL,
                                         100000000ULL,
                                         1000000000ULL,
                                         10000000000ULL,
                                         100000000000ULL,
                                         1000000000000ULL,
                                         10000000000000ULL,
                                         100000000000000ULL,
                                         1000000000000000ULL,
                                         10000000000000000ULL,
                                         100000000000000000ULL,
                                         1000000000000000000ULL,
                                         10000000000000000000ULL};
  using Text16 = number_text_digits::Text16;
  using Postgres = TextForm::Postgres;
  using DuckDB = TextForm::DuckDB;
  using Json = TextForm::Json;

  static inline uint32_t Digits(uint64_t value) {
    return number_text_digits::DigitCount(value);
  }

  template<typename T>
  static inline uint64_t Magnitude(T value) {
    if constexpr (std::is_signed<T>::value) {
      return value < 0 ? 0 - static_cast<uint64_t>(value)
                       : static_cast<uint64_t>(value);
    } else {
      return static_cast<uint64_t>(value);
    }
  }

  struct Portable {
    static constexpr bool NON_NEGATIVE = false;
    static inline char* WriteUnsigned(uint64_t value, char* out) {
      return WriteUnsignedExact(value, Digits(value), out);
    }
    static inline char* WriteUnsignedExact(uint64_t value, uint32_t digits,
                                           char* out) {
      char* end = out + digits;
      char* pos = end;
      while (value >= 100) {
        pos -= 2;
        memcpy(pos, fmt::detail::digits2(value % 100), 2);
        value /= 100;
      }
      if (value >= 10) {
        pos -= 2;
        memcpy(pos, fmt::detail::digits2(value), 2);
      } else {
        *--pos = static_cast<char>('0' + value);
      }
      return end;
    }
    static inline Text16 SixteenDigits(uint64_t high, uint64_t low) {
      return number_text_digits::SixteenDigitsText(high, low);
    }
    static inline Text16 SixteenDigits(uint64_t value) {
      return SixteenDigits(value / 100000000, value % 100000000);
    }
    static inline Text16 SixteenDigits(uint64_t high, uint64_t low,
                                       int& significant) {
      const Text16 text = SixteenDigits(high, low);
      significant = number_text_digits::SignificantDigits(text);
      return text;
    }
    static inline char* WriteSigned(int64_t value, char* out) {
      if (value < 0) {
        *out++ = '-';
        return WriteUnsigned(0 - static_cast<uint64_t>(value), out);
      }
      return WriteUnsigned(static_cast<uint64_t>(value), out);
    }
  };

#if DUCKDB_NUMBER_TEXT_SIMD
  struct Tree {
    static constexpr bool NON_NEGATIVE = false;
    static inline char* WriteUnsigned(uint64_t value, char* out) {
      using namespace number_text_simd;
      if (value < 10000) {
        return WriteBelow1e4(static_cast<uint32_t>(value), out);
      }
      if (value < BELOW_17_DIGITS) {
        return TreeBelow1e16(value, out);
      }
      return Above1e16(value, out);
    }
    static inline char* WriteSigned(int64_t value, char* out) {
      *out = '-';
      out += value < 0;
      return WriteUnsigned(Magnitude(value), out);
    }
    static inline char* WriteUnsignedExact(uint64_t value, uint32_t digits,
                                           char* out) {
      return number_text_simd::WriteExact(value, digits, out);
    }
    static inline Text16 SixteenDigits(uint64_t high, uint64_t low) {
      return number_text_simd::SixteenDigits(high, low);
    }
    static inline Text16 SixteenDigits(uint64_t value) {
      return number_text_simd::SixteenDigits(value);
    }
    static inline Text16 SixteenDigits(uint64_t high, uint64_t low,
                                       int& significant) {
      return number_text_simd::SixteenDigits(high, low, significant);
    }
  };

  struct Mixed {
    static constexpr bool NON_NEGATIVE = false;
    static inline char* WriteUnsigned(uint64_t value, char* out) {
      using namespace number_text_simd;
      if (value < BELOW_17_DIGITS) {
        return MixedBelow1e16(value, out);
      }
      return Above1e16(value, out);
    }
    static inline char* WriteSigned(int64_t value, char* out) {
      *out = '-';
      out += value < 0;
      return WriteUnsigned(Magnitude(value), out);
    }
    static inline char* WriteUnsignedExact(uint64_t value, uint32_t digits,
                                           char* out) {
      return number_text_simd::WriteExact(value, digits, out);
    }
    static inline Text16 SixteenDigits(uint64_t high, uint64_t low) {
      return number_text_simd::SixteenDigits(high, low);
    }
    static inline Text16 SixteenDigits(uint64_t value) {
      return number_text_simd::SixteenDigits(value);
    }
    static inline Text16 SixteenDigits(uint64_t high, uint64_t low,
                                       int& significant) {
      return number_text_simd::SixteenDigits(high, low, significant);
    }
  };

  using Default = Tree;
#else
  using Default = Portable;
#endif

#if defined(__x86_64__)
  struct Ifma {
    static constexpr bool NON_NEGATIVE = false;
    IRS_TARGET_AVX512_IFMA static inline char* WriteUnsigned(uint64_t value,
                                                             char* out) {
      using namespace number_text_ifma;
      if (value < 100000000) {
        return StoreUpToEight(out, value);
      }
      if (value < BELOW_17_DIGITS) {
        return StoreUpToSixteen(out, value);
      }
      return StoreAboveSixteen(out, value);
    }
    IRS_TARGET_AVX512_IFMA static inline char* WriteSigned(int64_t value,
                                                           char* out) {
      *out = '-';
      out += value < 0;
      return WriteUnsigned(Magnitude(value), out);
    }
    IRS_TARGET_AVX512_IFMA static inline char* WriteUnsignedExact(
      uint64_t value, uint32_t, char* out) {
      return WriteUnsigned(value, out);
    }
    IRS_TARGET_AVX512_IFMA static inline Text16 SixteenDigits(uint64_t high,
                                                              uint64_t low) {
      return Text16(number_text_ifma::SixteenDigits(high, low));
    }
    IRS_TARGET_AVX512_IFMA static inline Text16 SixteenDigits(uint64_t value) {
      return Text16(number_text_ifma::SixteenDigits(value));
    }
    IRS_TARGET_AVX512_IFMA static inline Text16 SixteenDigits(
      uint64_t high, uint64_t low, int& significant) {
      const __m128i text = number_text_ifma::SixteenDigits(high, low);
      significant = 32 - std::countl_zero(static_cast<uint32_t>(
                           _mm_cmpgt_epi8_mask(text, _mm_set1_epi8('0'))));
      return Text16(text);
    }
    static char* WriteUnsignedOutOfLine(uint64_t value, char* out);
    static char* WriteSignedOutOfLine(int64_t value, char* out);
  };

  struct IfmaMixed {
    static constexpr bool NON_NEGATIVE = false;
    IRS_TARGET_AVX512_IFMA static inline char* WriteUnsigned(uint64_t value,
                                                             char* out) {
      using namespace number_text_ifma;
      if (value < BELOW_17_DIGITS) {
        return StoreUpToSixteen(out, value);
      }
      return StoreAboveSixteen(out, value);
    }
    IRS_TARGET_AVX512_IFMA static inline char* WriteSigned(int64_t value,
                                                           char* out) {
      *out = '-';
      out += value < 0;
      return WriteUnsigned(Magnitude(value), out);
    }
    IRS_TARGET_AVX512_IFMA static inline char* WriteUnsignedExact(
      uint64_t value, uint32_t, char* out) {
      return WriteUnsigned(value, out);
    }
    IRS_TARGET_AVX512_IFMA static inline Text16 SixteenDigits(uint64_t high,
                                                              uint64_t low) {
      return Text16(number_text_ifma::SixteenDigits(high, low));
    }
    IRS_TARGET_AVX512_IFMA static inline Text16 SixteenDigits(uint64_t value) {
      return Text16(number_text_ifma::SixteenDigits(value));
    }
    IRS_TARGET_AVX512_IFMA static inline Text16 SixteenDigits(
      uint64_t high, uint64_t low, int& significant) {
      const __m128i text = number_text_ifma::SixteenDigits(high, low);
      significant = 32 - std::countl_zero(static_cast<uint32_t>(
                           _mm_cmpgt_epi8_mask(text, _mm_set1_epi8('0'))));
      return Text16(text);
    }
  };
#endif

  template<typename ARCH>
  struct NonNegative : ARCH {
    static constexpr bool NON_NEGATIVE = true;
    [[gnu::always_inline]] static inline char* WriteSigned(int64_t value,
                                                           char* out) {
      return ARCH::WriteUnsigned(static_cast<uint64_t>(value), out);
    }
  };

  struct IntegerChoice {
    bool mixed;
    bool non_negative;

    void Merge(const IntegerChoice& other) {
      mixed = mixed || other.mixed;
      non_negative = non_negative && other.non_negative;
    }
  };

  template<typename T, typename VALUE>
  static IntegerChoice ChooseIntegers(idx_t count, VALUE&& value) {
    IntegerChoice choice{false, true};
    if constexpr (std::is_signed<T>::value) {
      for (idx_t i = 0; i < count; i++) {
        if (static_cast<T>(value(i)) < 0) {
          choice.non_negative = false;
          break;
        }
      }
    }
    const idx_t sample = std::min<idx_t>(count, SHAPE_SAMPLE);
    idx_t changes = 0;
    uint32_t previous = 0;
    for (idx_t i = 0; i < sample; i++) {
      const uint32_t digits = Digits(Magnitude(static_cast<T>(value(i))));
      changes += i > 0 && digits != previous;
      previous = digits;
    }
    choice.mixed = changes * 16 > sample;
    return choice;
  }

  template<typename T, typename FN>
  static auto WithIntegers(const IntegerChoice& choice, FN&& fn) {
    if constexpr (std::is_signed<T>::value) {
      if (choice.non_negative) {
        return WithWriter<true>(choice.mixed, fn);
      }
    }
    return WithWriter<false>(choice.mixed, fn);
  }

  static char* WriteUnsigned(uint64_t value, char* out) {
#if defined(__x86_64__)
    if (irs::HasAvx512Ifma()) {
      return Ifma::WriteUnsignedOutOfLine(value, out);
    }
#endif
    return Default::WriteUnsigned(value, out);
  }
  static char* WriteSigned(int64_t value, char* out) {
#if defined(__x86_64__)
    if (irs::HasAvx512Ifma()) {
      return Ifma::WriteSignedOutOfLine(value, out);
    }
#endif
    return Default::WriteSigned(value, out);
  }
  static char* WriteUnsigned(uhugeint_t value, char* out);
  static char* WriteSigned(hugeint_t value, char* out);

  static constexpr uint32_t PART_DIGITS = 19;
  static char* WriteParts(std::span<const uint64_t> parts, char* out);

  template<typename T>
  static char* WriteDecimal(T value, uint8_t width, uint8_t scale, char* out);

  struct Wide {
    uint64_t upper;
    uint64_t lower;
  };

  static inline Wide Magnitude(hugeint_t value) {
    const auto upper = static_cast<uint64_t>(value.upper);
    if (value.upper < 0) {
      return {~upper + (value.lower == 0), 0 - value.lower};
    }
    return {upper, value.lower};
  }

  static inline uint32_t Digits(Wide value) {
    if (value.upper == 0) {
      return Digits(value.lower);
    }
    const auto bits =
      static_cast<uint32_t>(128 - std::countl_zero(value.upper));
    const uint32_t estimate = (bits * 1233) >> 12;
    const unsigned __int128 wide =
      static_cast<unsigned __int128>(value.upper) << 64 | value.lower;
    return estimate + (wide >= number_text_digits::WIDE_POWERS.value[estimate]);
  }

  struct DecimalPieces {
    uint64_t top;
    uint64_t middle;
    uint64_t low;
  };

  static constexpr uint64_t FIVE_TO_16 = 152587890625ULL;

  static inline uint64_t DivideByFiveTo16(uint64_t upper, uint64_t lower,
                                          uint64_t& remainder) {
#if defined(__x86_64__)
    uint64_t quotient;
    __asm__("divq %4"
            : "=a"(quotient), "=d"(remainder)
            : "a"(lower), "d"(upper), "rm"(FIVE_TO_16));
    return quotient;
#else
    const unsigned __int128 wide =
      static_cast<unsigned __int128>(upper) << 64 | lower;
    remainder = static_cast<uint64_t>(wide % FIVE_TO_16);
    return static_cast<uint64_t>(wide / FIVE_TO_16);
#endif
  }

  static inline DecimalPieces SplitDecimal(Wide value) {
    const uint64_t shifted_upper = value.upper >> 16;
    const uint64_t shifted_lower = value.upper << 48 | value.lower >> 16;
    uint64_t low;
    const uint64_t quotient =
      DivideByFiveTo16(shifted_upper % FIVE_TO_16, shifted_lower, low);
    const uint64_t rest = (shifted_upper / FIVE_TO_16) << 48 | quotient >> 16;
    const uint64_t top = rest / FIVE_TO_16;
    return {top, (rest - top * FIVE_TO_16) << 16 | (quotient & 0xFFFF),
            low << 16 | (value.lower & 0xFFFF)};
  }

  template<typename ARCH>
  [[gnu::always_inline]] static inline void StoreSixteen(uint64_t value,
                                                         char* out) {
    const Text16 text = ARCH::SixteenDigits(value);
    memcpy(out, &text, 16);
  }

  template<typename ARCH>
  [[gnu::always_inline]] static inline char* WriteUnsignedWith(Wide value,
                                                               char* out) {
    if (value.upper == 0) {
      return ARCH::WriteUnsigned(value.lower, out);
    }
    const DecimalPieces pieces = SplitDecimal(value);
    if (pieces.top != 0) {
      out = ARCH::WriteUnsigned(pieces.top, out);
      StoreSixteen<ARCH>(pieces.middle, out);
      out += 16;
    } else {
      out = ARCH::WriteUnsigned(pieces.middle, out);
    }
    StoreSixteen<ARCH>(pieces.low, out);
    return out + 16;
  }

  template<typename ARCH>
  [[gnu::always_inline]] static inline char* WritePartsWith(
    std::span<const uint64_t> parts, char* out) {
    constexpr uint64_t SIXTEEN_DIGITS = POW10[16];
    out = ARCH::WriteUnsigned(parts.back(), out);
    for (auto i = parts.size() - 1; i-- > 0;) {
      const uint64_t part = parts[i];
      const uint64_t head = part / SIXTEEN_DIGITS;
      memcpy(out, fmt::detail::digits2(head / 10), 2);
      out[2] = static_cast<char>('0' + head % 10);
      StoreSixteen<ARCH>(part - head * SIXTEEN_DIGITS, out + PART_DIGITS - 16);
      out += PART_DIGITS;
    }
    return out;
  }

  template<typename ARCH>
  [[gnu::always_inline]] static inline char* WriteSignedWith(hugeint_t value,
                                                             char* out) {
    *out = '-';
    out += value.upper < 0;
    return WriteUnsignedWith<ARCH>(Magnitude(value), out);
  }

  template<typename T>
  static inline uint32_t DecimalSize(T value, uint8_t scale) {
    const uint32_t negative = value < 0;
    const uint32_t digits = Digits(Magnitude(value));
    if (scale == 0) {
      return negative + digits;
    }
    return negative + std::max<uint32_t>(digits, uint32_t(scale) + 1) + 1;
  }

  template<typename ARCH>
  [[gnu::always_inline]] static inline char* WriteDecimalMagnitude(
    uint64_t magnitude, uint8_t scale, char* out) {
    if (scale == 0) {
      return ARCH::WriteUnsignedExact(magnitude, Digits(magnitude), out);
    }
    const uint64_t power = POW10[scale];
    const uint64_t integer = magnitude / power;
    out = ARCH::WriteUnsignedExact(integer, Digits(integer), out);
    char* end = ARCH::WriteUnsignedExact(power + magnitude % power,
                                         uint32_t(scale) + 1, out);
    *out = '.';
    return end;
  }

  template<typename ARCH>
  [[gnu::always_inline]] static inline char* WriteDecimalMagnitude(
    Wide magnitude, uint8_t scale, char* out) {
    if (magnitude.upper == 0 && scale < 19) {
      return WriteDecimalMagnitude<ARCH>(magnitude.lower, scale, out);
    }
    if (scale == 0) {
      return WriteUnsignedWith<ARCH>(magnitude, out);
    }
    const DecimalPieces pieces = SplitDecimal(magnitude);
    char text[48];
    StoreSixteen<ARCH>(pieces.top, text);
    StoreSixteen<ARCH>(pieces.middle, text + 16);
    StoreSixteen<ARCH>(pieces.low, text + 32);
    const uint32_t digits =
      std::max<uint32_t>(Digits(magnitude), uint32_t(scale) + 1);
    const uint32_t integer = digits - scale;
    const char* start = text + 48 - digits;
    memcpy(out, start, integer);
    out[integer] = '.';
    memcpy(out + integer + 1, start + integer, scale);
    return out + digits + 1;
  }

  template<typename ARCH, typename T>
  [[gnu::always_inline]] static inline char* WriteDecimalWith(T value,
                                                              uint8_t scale,
                                                              char* out) {
    *out = '-';
    out += value < 0;
    return WriteDecimalMagnitude<ARCH>(Magnitude(value), scale, out);
  }

  template<typename FORM, typename T>
  static char* WriteFloat(T value, char* out);

 private:
  template<bool NON_NEGATIVE, typename ARCH>
  using Policy =
    typename std::conditional<NON_NEGATIVE, NonNegative<ARCH>, ARCH>::type;

#if defined(__x86_64__)
  template<typename ARCH, typename FN>
  IRS_TARGET_AVX512_IFMA static auto CallIfma(FN& fn) {
    return fn(ARCH{});
  }
#endif

  template<bool NON_NEGATIVE, typename FN>
  static auto WithWriter(bool mixed, FN& fn) {
#if defined(__x86_64__)
    if (irs::HasAvx512Ifma()) {
      return mixed ? CallIfma<Policy<NON_NEGATIVE, IfmaMixed>>(fn)
                   : CallIfma<Policy<NON_NEGATIVE, Ifma>>(fn);
    }
#endif
#if DUCKDB_NUMBER_TEXT_SIMD
    return mixed ? fn(Policy<NON_NEGATIVE, Mixed>{})
                 : fn(Policy<NON_NEGATIVE, Tree>{});
#else
    return fn(Policy<NON_NEGATIVE, Portable>{});
#endif
  }
};

template<>
char* NumberText::WriteFloat<NumberText::Postgres, double>(double value,
                                                           char* out);
template<>
char* NumberText::WriteFloat<NumberText::Postgres, float>(float value,
                                                          char* out);
template<>
char* NumberText::WriteFloat<NumberText::DuckDB, double>(double value,
                                                         char* out);
template<>
char* NumberText::WriteFloat<NumberText::DuckDB, float>(float value, char* out);
template<>
char* NumberText::WriteFloat<NumberText::Json, double>(double value, char* out);
template<>
char* NumberText::WriteFloat<NumberText::Json, float>(float value, char* out);

}  // namespace duckdb
