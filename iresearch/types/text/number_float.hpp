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

#include "iresearch/types/text/number.hpp"

#ifndef FMT_ZMIJ_ONLY
#define FMT_ZMIJ_ONLY
#endif
#include <absl/base/internal/endian.h>
#include <absl/base/optimization.h>

#include <bit>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "fmt/format-inl.h"

namespace duckdb {
namespace number_text_float {

struct Tables {
  alignas(16) uint8_t point_shuffle[17][16];
  char digit_pairs[200];
};

constexpr Tables MakeTables() {
  Tables t{};
  for (int point = 0; point <= 16; point++) {
    for (int i = 0; i < 16; i++) {
      t.point_shuffle[point][i] = static_cast<uint8_t>(i < point    ? i
                                                       : i == point ? 0x80
                                                                    : i - 1);
    }
  }
  for (int i = 0; i < 100; i++) {
    t.digit_pairs[2 * i] = static_cast<char>('0' + i / 10);
    t.digit_pairs[2 * i + 1] = static_cast<char>('0' + i % 10);
  }
  return t;
}

ABSL_CACHELINE_ALIGNED inline constexpr Tables TABLES = MakeTables();

constexpr uint64_t Pow10(int exponent) {
  uint64_t result = 1;
  for (int i = 0; i < exponent; i++) {
    result *= 10;
  }
  return result;
}

template<typename T>
struct Traits;

template<>
struct Traits<double> {
  using Bits = uint64_t;
  static constexpr int SIG_BITS = 52;
  static constexpr int EXP_MASK = 0x7ff;
};

template<>
struct Traits<float> {
  using Bits = uint32_t;
  static constexpr int SIG_BITS = 23;
  static constexpr int EXP_MASK = 0xff;
};

template<typename FORM, typename T>
struct Layout;

template<typename T>
struct Layout<NumberText::Postgres, T> {
  static constexpr int MIN_POINT = -3;
  static constexpr int MAX_POINT = std::is_same_v<T, float> ? 6 : 15;
  static constexpr bool POINT_ZERO = false;
  static constexpr bool SIGNED_EXPONENT = true;
};

template<typename T>
struct Layout<NumberText::DuckDB, T> {
  static constexpr int MIN_POINT = -3;
  static constexpr int MAX_POINT = std::is_same_v<T, float> ? 7 : 16;
  static constexpr bool POINT_ZERO = false;
  static constexpr bool SIGNED_EXPONENT = true;
};

template<typename T>
struct Layout<NumberText::Json, T> {
  static constexpr int MIN_POINT = -5;
  static constexpr int MAX_POINT = 21;
  static constexpr bool POINT_ZERO = true;
  static constexpr bool SIGNED_EXPONENT = false;
};

struct Digits {
#if FMT_ZMIJ_USE_SSE4_1
  __m128i text;
#else
  char text[16];
#endif
  char seventeenth;
  int count;
  int point;
};

template<typename ARCH, typename T>
[[gnu::always_inline]] inline Digits ShortestDigits(T value) {
  const auto decimal = fmt::detail::to_decimal_digits(value);
  int counted;
  const NumberText::Text16 text =
    ARCH::SixteenDigits(decimal.hi, decimal.lo, counted);
  Digits digits;
#if FMT_ZMIJ_USE_SSE4_1
  digits.text = __m128i(text);
#else
  memcpy(digits.text, &text, 16);
#endif
  digits.seventeenth = decimal.extra;
  __asm__("" : "+r"(counted));
  digits.count = decimal.num_digits != 0 ? decimal.num_digits : counted;
  __builtin_assume(digits.count >= 0 && digits.count <= 17);
  digits.point = decimal.exponent + 1;
  return digits;
}

[[gnu::always_inline]] inline void Store17(char* out, const Digits& digits) {
#if FMT_ZMIJ_USE_SSE4_1
  _mm_storeu_si128(reinterpret_cast<__m128i*>(out), digits.text);
#else
  memcpy(out, digits.text, 16);
#endif
  out[16] = digits.seventeenth;
}

[[gnu::always_inline]] inline void WriteWithPoint(char* out,
                                                  const Digits& digits,
                                                  int point) {
#if FMT_ZMIJ_USE_SSE4_1
  const __m128i shuffle = _mm_load_si128(
    reinterpret_cast<const __m128i*>(TABLES.point_shuffle[point]));
  _mm_storeu_si128(reinterpret_cast<__m128i*>(out),
                   _mm_shuffle_epi8(digits.text, shuffle));
  out[16] = static_cast<char>(_mm_extract_epi8(digits.text, 15));
#else
  memcpy(out, digits.text, static_cast<size_t>(point));
  memcpy(out + point + 1, digits.text + point, static_cast<size_t>(16 - point));
#endif
  out[17] = digits.seventeenth;
  out[point] = '.';
}

template<bool SIGNED_EXPONENT>
[[gnu::always_inline]] inline char* WriteExponent(char* out, int exponent) {
  const auto k = static_cast<uint32_t>(exponent < 0 ? -exponent : exponent);
  const uint32_t hundreds = (k * 5243) >> 19;
  const auto two =
    absl::little_endian::Load16(TABLES.digit_pairs + (k - hundreds * 100) * 2);
  const int length = 1 + (SIGNED_EXPONENT || k >= 10) + (k >= 100);
  const uint64_t text =
    (('0' + hundreds) | (static_cast<uint64_t>(two) << 8)) >>
    (8 * (3 - length));
  const bool with_sign = SIGNED_EXPONENT || exponent < 0;
  const uint64_t sign = exponent < 0 ? '-' : '+';
  const uint64_t word = with_sign ? uint64_t('e') | sign << 8 | text << 16
                                  : uint64_t('e') | text << 8;
  absl::little_endian::Store64(out, word);
  return out + 1 + with_sign + length;
}

template<typename FORM>
[[gnu::noinline]] inline char* WriteSpecial(bool negative, bool nan, bool zero,
                                            char* out) {
  if constexpr (std::is_same_v<FORM, NumberText::DuckDB>) {
    *out = '-';
    out += negative;
    memcpy(out, zero ? "0   " : nan ? "nan " : "inf ", 4);
    return out + (zero ? 1 : 3);
  } else {
    constexpr bool IS_JSON = std::is_same_v<FORM, NumberText::Json>;
    if (zero) {
      *out = '-';
      out += negative;
      memcpy(out, "0.0", 3);
      return out + (IS_JSON ? 3 : 1);
    }
    *out = '"';
    out += IS_JSON;
    if (nan) {
      memcpy(out, "NaN\"", 4);
      return out + 3 + IS_JSON;
    }
    *out = '-';
    out += negative;
    memcpy(out, "Infinity\"", 9);
    return out + 8 + IS_JSON;
  }
}

template<typename FORM, typename ARCH>
[[gnu::noinline]] inline char* WriteWhole(uint64_t integer, bool negative,
                                          char* out) {
  *out = '-';
  if constexpr (requires { ARCH::WriteUnsignedOutOfLine(integer, out); }) {
    out = ARCH::WriteUnsignedOutOfLine(integer, out + negative);
  } else {
    out = ARCH::WriteUnsigned(integer, out + negative);
  }
  if constexpr (std::is_same_v<FORM, NumberText::Json>) {
    memcpy(out, ".0", 2);
    return out + 2;
  }
  return out;
}

template<typename FORM, typename ARCH, typename T>
[[gnu::always_inline]] inline char* WriteShortest(T value, bool negative,
                                                  char* out) {
  using LAYOUT = Layout<FORM, T>;
  const Digits digits = ShortestDigits<ARCH>(value);
  const int point = digits.point;
  const int count = digits.count;
  *out = '-';
  out += negative;
  if (point >= LAYOUT::MIN_POINT && point <= LAYOUT::MAX_POINT) {
    if (point <= 0) {
      memcpy(out, "0.000000", 8);
      char* start = out + 2 - point;
      Store17(start, digits);
      return start + count;
    }
    if (point >= count) {
      Store17(out, digits);
      if constexpr (LAYOUT::MAX_POINT > 17) {
        memcpy(out + 17, "00000000", 8);
      }
      if constexpr (LAYOUT::POINT_ZERO) {
        memcpy(out + point, ".0", 2);
        return out + point + 2;
      }
      return out + point;
    }
    WriteWithPoint(out, digits, point);
    return out + count + 1;
  }
  WriteWithPoint(out, digits, 1);
  char* end = out + count + (count > 1);
  return WriteExponent<LAYOUT::SIGNED_EXPONENT>(end, point - 1);
}

template<typename FORM, typename ARCH, typename T>
[[gnu::noinline]] inline char* WriteSubnormal(T value, bool negative,
                                              char* out) {
  return WriteShortest<FORM, ARCH>(value, negative, out);
}

template<typename FORM, typename ARCH, typename T>
[[gnu::always_inline]] inline char* WriteFloat(T value, char* out) {
  using TRAITS = Traits<T>;
  using FMT_TRAITS = fmt::zmij::detail::float_traits<T>;
  using LAYOUT = Layout<FORM, T>;
  const auto bits = std::bit_cast<typename TRAITS::Bits>(value);
  const bool negative = (bits >> (sizeof(bits) * 8 - 1)) != 0;
  const auto magnitude = static_cast<typename TRAITS::Bits>(bits << 1);
  const auto raw_exponent = static_cast<int>(FMT_TRAITS::get_exp(bits));
  if (raw_exponent == TRAITS::EXP_MASK || magnitude == 0) [[unlikely]] {
    const bool nan = raw_exponent == TRAITS::EXP_MASK &&
                     (bits << (sizeof(bits) * 8 - TRAITS::SIG_BITS)) != 0;
    return WriteSpecial<FORM>(negative, nan, magnitude == 0, out);
  }
  constexpr int ONE_EXPONENT = TRAITS::EXP_MASK >> 1;
  const auto fraction_bits =
    static_cast<unsigned>(TRAITS::SIG_BITS - (raw_exponent - ONE_EXPONENT));
  auto significand_mask =
    static_cast<typename TRAITS::Bits>((uint64_t(1) << TRAITS::SIG_BITS) - 1);
  if constexpr (std::is_same_v<T, double>) {
    __asm__("" : "+r"(significand_mask));
  }
  const uint64_t significand =
    (bits & significand_mask) | (uint64_t(1) << TRAITS::SIG_BITS);
  constexpr uint64_t INTEGER_LIMIT =
    Pow10(LAYOUT::MAX_POINT < 16 ? LAYOUT::MAX_POINT : 16);
  if constexpr (std::is_same_v<T, float>) {
    const uint64_t integer = significand >> (fraction_bits & 63);
    if (fraction_bits <= static_cast<unsigned>(TRAITS::SIG_BITS) &&
        (integer << fraction_bits) == significand && integer < INTEGER_LIMIT) {
      return WriteWhole<FORM, ARCH>(integer, negative, out);
    }
  } else if (fraction_bits <=
             static_cast<unsigned>(std::countr_zero(significand))) {
    const uint64_t integer = significand >> fraction_bits;
    if (integer < INTEGER_LIMIT) {
      return WriteWhole<FORM, ARCH>(integer, negative, out);
    }
  }
  if (FMT_TRAITS::get_exp(FMT_TRAITS::to_bits(value)) == 0) [[unlikely]] {
    return WriteSubnormal<FORM, ARCH>(value, negative, out);
  }
  return WriteShortest<FORM, ARCH>(value, negative, out);
}

}  // namespace number_text_float
}  // namespace duckdb
