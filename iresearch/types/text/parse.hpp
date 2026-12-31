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
#include <absl/base/optimization.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>

#include <array>
#include <bit>
#include <cstring>
#include <type_traits>

#include "fast_float/fast_float.h"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/operator/temporal_cast.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

inline bool DigitsAreValid(uint64_t chunk) {
  const uint64_t high = chunk & 0xF0F0F0F0F0F0F0F0ULL;
  const uint64_t carried =
    ((chunk + 0x0606060606060606ULL) & 0xF0F0F0F0F0F0F0F0ULL) >> 4;
  return (high | carried) == 0x3333333333333333ULL;
}

inline uint64_t EightDigits(uint64_t chunk) {
  chunk = (chunk & 0x0F0F0F0F0F0F0F0FULL) * 2561 >> 8;
  chunk = (chunk & 0x00FF00FF00FF00FFULL) * 6553601 >> 16;
  return (chunk & 0x0000FFFF0000FFFFULL) * 42949672960001ULL >> 32;
}

[[gnu::always_inline]] inline bool ChunkDigits(uint64_t chunk, idx_t count,
                                               uint64_t& out) {
  if (count < 8) {
    chunk =
      (chunk << ((8 - count) * 8)) | (0x3030303030303030ULL >> (count * 8));
  }
  if (!DigitsAreValid(chunk)) {
    return false;
  }
  out = EightDigits(chunk);
  return true;
}

[[gnu::always_inline]] inline bool SwarDigits(const char* value, idx_t count,
                                              uint64_t& out) {
  return ChunkDigits(absl::little_endian::Load64(value), count, out);
}

inline bool ScalarDigits(const char* value, idx_t count, uint64_t& out) {
  uint64_t result = 0;
  for (idx_t pos = 0; pos < count; pos++) {
    const auto digit = static_cast<uint8_t>(value[pos] - '0');
    if (digit > 9) {
      return false;
    }
    result = result * 10 + digit;
  }
  out = result;
  return true;
}

[[gnu::always_inline]] inline idx_t FindByte(const char* value, idx_t size,
                                             const char* limit, char byte) {
  const uint64_t pattern = SwarWord::Repeat(static_cast<uint8_t>(byte));
  for (idx_t pos = 0; pos < size; pos += 8) {
    if (value + pos + 8 > limit) {
      for (; pos < size; pos++) {
        if (value[pos] == byte) {
          return pos;
        }
      }
      return size;
    }
    const auto chunk = absl::little_endian::Load64(value + pos);
    const uint64_t found = SwarWord::MaybeZeroBytes(chunk ^ pattern);
    if (found) {
      return std::min<idx_t>(pos + (std::countr_zero(found) >> 3), size);
    }
  }
  return size;
}

[[gnu::always_inline]] inline bool ParseDigits(const char* value, idx_t count,
                                               const char* limit,
                                               uint64_t& out) {
  if (count == 0 || count > 16) {
    return false;
  }
  if (count <= 8) {
    return value + 8 <= limit ? SwarDigits(value, count, out)
                              : ScalarDigits(value, count, out);
  }
  uint64_t high;
  uint64_t low;
  if (!SwarDigits(value, count - 8, high) ||
      !SwarDigits(value + count - 8, 8, low)) {
    return false;
  }
  out = high * 100000000ULL + low;
  return true;
}

template<typename T>
[[gnu::always_inline]] inline bool FastInteger(const char* value, idx_t size,
                                               const char* limit, T& out) {
  if (size == 0) {
    return false;
  }
  idx_t pos = 0;
  bool negative = false;
  if (std::is_signed_v<T> && value[0] == '-') {
    negative = true;
    pos = 1;
  }
  uint64_t result;
  if (!ParseDigits(value + pos, size - pos, limit, result)) {
    return false;
  }
  if (negative) {
    if (result > static_cast<uint64_t>(NumericLimits<T>::Maximum()) + 1) {
      return false;
    }
    out = static_cast<T>(-static_cast<int64_t>(result));
    return true;
  }
  if (result > static_cast<uint64_t>(NumericLimits<T>::Maximum())) {
    return false;
  }
  out = static_cast<T>(result);
  return true;
}

struct SplitNumber {
  const char* digits;
  idx_t remaining;
  idx_t integer_digits;
  idx_t fraction_digits;
  bool negative;
  bool dot;
};

[[gnu::always_inline]] inline bool SplitDecimalDigits(const char* value,
                                                      idx_t size,
                                                      const char* limit,
                                                      char separator,
                                                      SplitNumber& split) {
  if (size == 0) {
    return false;
  }
  idx_t pos = 0;
  split.negative = false;
  if (value[0] == '-') {
    split.negative = true;
    pos = 1;
  }
  split.digits = value + pos;
  split.remaining = size - pos;
  split.integer_digits =
    FindByte(split.digits, split.remaining, limit, separator);
  split.dot = split.integer_digits < split.remaining;
  split.fraction_digits =
    split.dot ? split.remaining - split.integer_digits - 1 : 0;
  return split.integer_digits != 0 &&
         !(split.dot && split.fraction_digits == 0);
}

[[gnu::always_inline]] inline bool JoinedDigits(const SplitNumber& split,
                                                const char* limit,
                                                uint64_t& out) {
  const char* digits = split.digits;
  if (split.dot && split.remaining <= 9 && digits + 8 <= limit) {
    auto chunk = absl::little_endian::Load64(digits);
    const uint64_t integer_bytes =
      ~uint64_t(0) >> (64 - 8 * split.integer_digits);
    chunk = (chunk & integer_bytes) | ((chunk >> 8) & ~integer_bytes);
    if (split.remaining == 9) {
      chunk = (chunk & 0x00FFFFFFFFFFFFFFULL) |
              (static_cast<uint64_t>(static_cast<uint8_t>(digits[8])) << 56);
    }
    return ChunkDigits(chunk, split.remaining - 1, out);
  }
  uint64_t integer;
  if (!ParseDigits(digits, split.integer_digits, limit, integer)) {
    return false;
  }
  uint64_t fraction = 0;
  if (split.dot && !ParseDigits(digits + split.integer_digits + 1,
                                split.fraction_digits, limit, fraction)) {
    return false;
  }
  out = integer * kPowersOfTen<uint64_t>[split.fraction_digits] + fraction;
  return true;
}

struct DigitPlaces {
  static constexpr idx_t kChars = 16;

  ABSL_CACHELINE_ALIGNED static constexpr auto kSources = [] {
    using Sources = std::array<uint8_t, kChars>;
    constexpr uint8_t kNoChar = 0x80;
    std::array<std::array<Sources, 2 * kChars>, kChars + 1> table{};
    for (idx_t end = 0; end <= kChars; end++) {
      for (idx_t dot = 0; dot <= end; dot++) {
        const idx_t zeros = kChars - end + (dot != end);
        for (idx_t place = 0; place < kChars; place++) {
          const idx_t digit = place < zeros ? 0 : place - zeros;
          table[end][dot][place] =
            place < zeros ? kNoChar
                          : static_cast<uint8_t>(digit + (digit >= dot));
        }
      }
    }
    return table;
  }();
};

[[gnu::always_inline]] inline uint64_t DigitsBefore(
  const irs::simd::U8x16& chars, idx_t end, idx_t dot) {
  namespace simd = irs::simd;
  const auto digits = simd::Lookup16(
    chars, simd::Load<simd::U8x16>(DigitPlaces::kSources[end][dot].data()));
  const auto pairs = simd::MulAddPairs<16>(
    digits,
    simd::I8x16{10, 1, 10, 1, 10, 1, 10, 1, 10, 1, 10, 1, 10, 1, 10, 1});
  const auto fours = std::bit_cast<simd::U64x2>(
    simd::MulAddPairs(pairs, simd::I16x8{100, 1, 100, 1, 100, 1, 100, 1}));
  const auto eights = (fours & 0xFFFFFFFF) * 10000 + (fours >> 32);
  return eights[0] * 100000000 + eights[1];
}

[[gnu::always_inline]] inline irs::simd::U8x16 FirstChars(const char* value,
                                                          idx_t size) {
  namespace simd = irs::simd;
  if (size > DigitPlaces::kChars) {
    return simd::Load<simd::U8x16>(value);
  }
  const auto tail = std::max<idx_t>(size, 8) - 8;
  return std::bit_cast<simd::U8x16>(
    simd::U64x2{absl::little_endian::Load64(value),
                absl::little_endian::Load64(value + tail) >>
                  ((DigitPlaces::kChars - size) % 8 * 8)});
}

[[gnu::always_inline]] inline irs::simd::U8x16 FirstChars(
  const string_t& text) {
  namespace simd = irs::simd;
  if (!text.IsInlined()) {
    return FirstChars(text.GetPointer(), text.GetSize());
  }
  return __builtin_shufflevector(simd::Load<simd::U8x16>(&text), simd::U8x16{},
                                 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
                                 17, 18, 19);
}

struct DecimalShape {
  int64_t minus;
  idx_t has_dot;
  idx_t dot;
};

[[gnu::always_inline]] inline bool FindDecimalShape(irs::simd::U8x16& chars,
                                                    const char* value,
                                                    idx_t size, char separator,
                                                    DecimalShape& shape) {
  namespace simd = irs::simd;
  static constexpr idx_t kChars = DigitPlaces::kChars;
  if (size - 1 >= 2 * kChars) {
    return false;
  }
  shape.minus =
    static_cast<int64_t>(uint64_t{static_cast<uint8_t>(value[0] ^ '-')} - 1) >>
    63;
  chars =
    (chars - uint8_t{'0'}) ^
    std::bit_cast<simd::U8x16>(simd::U64x2{
      static_cast<uint64_t>(shape.minus) & static_cast<uint8_t>('-' - '0'), 0});
  uint64_t numeric = simd::MoveMask(chars < uint8_t{10});
  if (size > kChars) {
    const auto last =
      simd::Load<simd::U8x16>(value + size - kChars) - uint8_t{'0'};
    numeric |= uint64_t{simd::MoveMask(last < uint8_t{10})} << (size - kChars);
  }
  const uint64_t size_bit = uint64_t{1} << size;
  const uint64_t other = (size_bit - 1) & ~numeric;
  shape.has_dot = other != 0;
  shape.dot = std::countr_zero(other | size_bit);
  return (other & (other - 1)) == 0 &&
         (!shape.has_dot || value[shape.dot] == separator) &&
         size + shape.minus != shape.has_dot;
}

template<typename T>
[[gnu::always_inline]] inline bool FastDecimal(irs::simd::U8x16 chars,
                                               const char* value, idx_t size,
                                               T& out, char separator,
                                               uint8_t width, uint8_t scale) {
  namespace simd = irs::simd;
  static constexpr idx_t kChars = DigitPlaces::kChars;
  static constexpr bool kNarrow = sizeof(T) <= sizeof(int64_t);
  using Number = std::conditional_t<kNarrow, uint64_t, unsigned __int128>;
  DecimalShape shape;
  if (!FindDecimalShape(chars, value, size, separator, shape)) {
    return false;
  }
  const auto [minus, has_dot, dot] = shape;
  const idx_t cut = dot + has_dot + scale;
  const idx_t end = std::min(size, cut);
  Number number;
  if (end <= kChars) [[likely]] {
    number = DigitsBefore(chars, end, dot);
  } else {
    const idx_t begin = end - kChars;
    const bool dot_in_last = has_dot && dot >= begin;
    if (kNarrow && end + minus - has_dot > 19) {
      return false;
    }
    const auto last = simd::Load<simd::U8x16>(value + begin) - uint8_t{'0'};
    number = Number{DigitsBefore(chars, begin, std::min(dot, begin))} *
               kPowersOfTen<uint64_t>[kChars - dot_in_last] +
             DigitsBefore(last, kChars, dot_in_last ? dot - begin : kChars);
  }
  if (end != size) {
    number += value[end] >= '5';
  }
  const idx_t raise = cut - end;
  if (number >= kPowersOfTen<Number>[width - raise]) {
    return false;
  }
  using Signed = std::conditional_t<kNarrow, int64_t, __int128>;
  const Signed sign = minus;
  const auto result =
    (static_cast<Signed>(number * kPowersOfTen<Number>[raise]) ^ sign) - sign;
  if constexpr (kNarrow) {
    out = static_cast<T>(result);
  } else {
    out = hugeint_t::FromInt128(absl::int128(result));
  }
  return true;
}

[[gnu::always_inline]] inline bool FastDouble(const char* value, idx_t size,
                                              const char* limit, double& out,
                                              char separator) {
  SplitNumber split;
  if (!SplitDecimalDigits(value, size, limit, separator, split) ||
      split.integer_digits + split.fraction_digits > 15) {
    return false;
  }
  uint64_t mantissa;
  if (!JoinedDigits(split, limit, mantissa)) {
    return false;
  }
  const double magnitude =
    static_cast<double>(mantissa) / kPowersOfTen<double>[split.fraction_digits];
  out = split.negative ? -magnitude : magnitude;
  return true;
}

[[gnu::always_inline]] inline bool FastDate(const char* value, idx_t size,
                                            date_t& out) {
  if (size != 10) {
    return false;
  }
  const auto head = absl::little_endian::Load64(value);
  const auto tail = absl::little_endian::Load64(value + 2);
  if (((head >> 32) & 0xFF) != '-' || (head >> 56) != '-') {
    return false;
  }
  const uint64_t digits = (head & 0x00000000FFFFFFFFULL) |
                          ((head >> 8) & 0x0000FFFF00000000ULL) |
                          (tail & 0xFFFF000000000000ULL);
  if (!DigitsAreValid(digits)) {
    return false;
  }
  const uint64_t numbers = digits & 0x0F0F0F0F0F0F0F0FULL;
  const uint64_t pairs =
    (numbers * 10 + (numbers >> 8)) & 0x00FF00FF00FF00FFULL;
  const auto year =
    static_cast<int32_t>((pairs & 0xFF) * 100 + ((pairs >> 16) & 0xFF));
  const auto month = static_cast<int32_t>((pairs >> 32) & 0xFF);
  const auto day = static_cast<int32_t>(pairs >> 48);
  return year != 0 && Date::TryFromDate(year, month, day, out);
}

[[gnu::always_inline]] inline bool FastTime(const char* value, idx_t size,
                                            dtime_t& out) {
  static constexpr idx_t SECONDS_END = 8;
  static constexpr idx_t MAX_FRACTION = 6;
  if (size < SECONDS_END ||
      (size > SECONDS_END &&
       (size == SECONDS_END + 1 || value[SECONDS_END] != '.' ||
        size > SECONDS_END + 1 + MAX_FRACTION))) {
    return false;
  }
  const auto clock = absl::little_endian::Load64(value);
  static constexpr uint64_t COLONS = 0x0000FF0000FF0000ULL;
  if ((clock & COLONS) != 0x00003A00003A0000ULL) {
    return false;
  }
  const uint64_t digits = (clock & ~COLONS) | 0x0000300000300000ULL;
  if (!DigitsAreValid(digits)) {
    return false;
  }
  const uint64_t numbers = digits & 0x0F0F0F0F0F0F0F0FULL;
  const auto hour =
    static_cast<int64_t>((numbers & 0xFF) * 10 + ((numbers >> 8) & 0xFF));
  const auto minute = static_cast<int64_t>(((numbers >> 24) & 0xFF) * 10 +
                                           ((numbers >> 32) & 0xFF));
  const auto second =
    static_cast<int64_t>(((numbers >> 48) & 0xFF) * 10 + (numbers >> 56));
  if (hour > 23 || minute > 59 || second > 59) {
    return false;
  }
  uint64_t fraction = 0;
  const idx_t fraction_digits = size > SECONDS_END ? size - SECONDS_END - 1 : 0;
  if (fraction_digits &&
      !ScalarDigits(value + SECONDS_END + 1, fraction_digits, fraction)) {
    return false;
  }
  static constexpr int64_t SCALE[] = {1000000, 100000, 10000, 1000, 100, 10, 1};
  out =
    dtime_t(((hour * 60 + minute) * 60 + second) * Interval::MICROS_PER_SEC +
            static_cast<int64_t>(fraction) * SCALE[fraction_digits]);
  return true;
}

[[gnu::always_inline]] inline bool FastTimestamp(const char* value, idx_t size,
                                                 timestamp_t& out) {
  static constexpr idx_t TIME_BEGIN = 11;
  if (size < TIME_BEGIN ||
      (value[TIME_BEGIN - 1] != ' ' && value[TIME_BEGIN - 1] != 'T')) {
    return false;
  }
  date_t date;
  dtime_t time;
  if (!FastTime(value + TIME_BEGIN, size - TIME_BEGIN, time) ||
      !FastDate(value, TIME_BEGIN - 1, date)) {
    return false;
  }
  out = timestamp_t(static_cast<int64_t>(date.days) * Interval::MICROS_PER_DAY +
                    time.value);
  return true;
}

struct TextParse {
  template<typename FORM>
  static constexpr bool STRICT_FORM =
    std::is_same_v<FORM, TextForm::DuckDBStrict>;
  template<typename FORM>
  static constexpr bool POSTGRES_FORM =
    std::is_same_v<FORM, TextForm::Postgres>;
  template<typename FORM>
  static constexpr bool JSON_FORM = std::is_same_v<FORM, TextForm::Json>;
  template<typename FORM>
  static constexpr bool TIMESTAMP_STRICT =
    STRICT_FORM<FORM> || POSTGRES_FORM<FORM>;

  static const char* Limit(const string_t& text) {
    const auto size = text.GetSize();
    return text.GetData() +
           (size <= string_t::INLINE_LENGTH ? string_t::INLINE_LENGTH : size);
  }

  template<typename FN>
  static auto WithDuckDBForm(bool strict, FN&& fn) {
    if (strict) {
      return fn(TextForm::DuckDBStrict());
    }
    return fn(TextForm::DuckDB());
  }

  template<typename T>
  static constexpr bool WIDE_INTEGER =
    std::is_same_v<T, hugeint_t> || std::is_same_v<T, uhugeint_t>;
  template<typename T>
  static constexpr bool INTEGER =
    (std::is_integral_v<T> && !std::is_same_v<T, bool>) || WIDE_INTEGER<T>;
  template<typename T>
  static constexpr bool SIGNED_INTEGER =
    std::is_same_v<T, hugeint_t> || std::is_signed_v<T>;

  template<typename FORM, typename T>
  [[gnu::always_inline]] static TextParsed Integer(const char* value,
                                                   idx_t size,
                                                   const char* limit, T& out) {
    static_assert(INTEGER<T>, "Integer parses integers");
    if (!(STRICT_FORM<FORM> && LeadingZero(value, size))) {
      if constexpr (WIDE_INTEGER<T>) {
        std::conditional_t<SIGNED_INTEGER<T>, int64_t, uint64_t> narrow;
        if (FastInteger(value, size, limit, narrow)) {
          out = T(narrow);
          return Parsed(size);
        }
      } else if (FastInteger<T>(value, size, limit, out)) {
        return Parsed(size);
      }
    }
    return IntegerSlow<FORM, T, false>(value, size, out);
  }

  template<typename T>
  static TextParsed IntegerPrefix(const char* value, idx_t size, T& out) {
    return IntegerSlow<TextForm::Postgres, T, true>(value, size, out);
  }

  template<typename T>
  [[gnu::noinline]] static TextParsed FloatPrefix(const char* value, idx_t size,
                                                  T& out) {
    const fast_float::parse_options options(
      fast_float::chars_format::general |
      fast_float::chars_format::allow_leading_plus |
      fast_float::chars_format::skip_white_space);
    const auto parsed =
      fast_float::from_chars_advanced(value, value + size, out, options);
    const auto position = static_cast<idx_t>(parsed.ptr - value);
    if (parsed.ec == std::errc::result_out_of_range) {
      return Failed(TextFailure::RANGE, position);
    }
    if (parsed.ec != std::errc()) {
      return Failed(TextFailure::SYNTAX, position);
    }
    return Parsed(position);
  }

  template<typename FORM, typename T>
  [[gnu::always_inline]] static TextParsed Float(const char* value, idx_t size,
                                                 const char* limit,
                                                 char separator, T& out) {
    if constexpr (std::is_same_v<T, double> && !JSON_FORM<FORM>) {
      if (!(STRICT_FORM<FORM> && LeadingZero(value, size)) &&
          FastDouble(value, size, limit, out, separator)) {
        return Parsed(size);
      }
    }
    return FloatSlow<FORM, T>(value, size, separator, out);
  }

  template<typename FORM, typename T>
  [[gnu::always_inline]] static TextParsed Number(const char* value, idx_t size,
                                                  const char* limit,
                                                  char separator, T& out) {
    if constexpr (INTEGER<T>) {
      return Integer<FORM>(value, size, limit, out);
    } else {
      return Float<FORM>(value, size, limit, separator, out);
    }
  }

  template<typename T>
  [[gnu::always_inline]] static TextParsed Decimal(
    const char* value, idx_t size, const char* limit, char separator,
    uint8_t width, uint8_t scale, T& out) {
    if (value + 8 <= limit &&
        FastDecimal<T>(FirstChars(value, size), value, size, out, separator,
                       width, scale)) {
      return Parsed(size);
    }
    return DecimalSlow<T>(value, size, separator, width, scale, out);
  }

  template<typename T>
  static bool Decimals(const string_t* texts, idx_t count, char separator,
                       uint8_t width, uint8_t scale, T* out) {
    for (idx_t i = 0; i < count; i++) {
      const auto& text = texts[i];
      const auto size = text.GetSize();
      if (!FastDecimal<T>(FirstChars(text), text.GetData(), size, out[i],
                          separator, width, scale) &&
          !DecimalSlow<T>(text.GetData(), size, separator, width, scale, out[i])
             .Ok()) {
        return false;
      }
    }
    return true;
  }

  [[gnu::always_inline]] static bool PlainDecimalSyntax(const char* value,
                                                        idx_t size,
                                                        const char* limit,
                                                        char separator) {
    if (value + 8 > limit || LeadingZero(value, size)) {
      return false;
    }
    auto chars = FirstChars(value, size);
    DecimalShape shape;
    return FindDecimalShape(chars, value, size, separator, shape) &&
           (!shape.has_dot || (shape.dot > static_cast<idx_t>(-shape.minus) &&
                               shape.dot + 1 < size));
  }

  static bool DecimalSyntax(const char* value, idx_t size, char separator) {
    DecimalSyntaxState syntax;
    hugeint_t integer;
    return ScanNumberText<DecimalSyntaxDigits>(value, size, separator, true,
                                               syntax) ||
           IntegerSlow<TextForm::Postgres, hugeint_t, false>(value, size,
                                                             integer)
               .failure != TextFailure::SYNTAX;
  }

  template<typename T>
  [[gnu::always_inline]] static bool FastTemporal(const char* value, idx_t size,
                                                  T& out, TextParsed& parsed) {
    parsed = Parsed(size);
    if constexpr (std::is_same_v<T, date_t>) {
      return FastDate(value, size, out);
    } else if constexpr (TemporalCast::IS_TIME<T>) {
      dtime_t micros;
      return FastTime(value, size, micros) && TemporalCast::Try(micros, out);
    } else {
      timestamp_t micros;
      if (!FastTimestamp(value, size, micros)) {
        return false;
      }
      if (!TemporalCast::Try(micros, out)) [[unlikely]] {
        parsed = Failed(TextFailure::RANGE, size);
      }
      return true;
    }
  }

  template<typename FORM, typename T>
  [[gnu::always_inline]] static TextParsed Temporal(const char* value,
                                                    idx_t size, T& out) {
    TextParsed parsed;
    if (FastTemporal(value, size, out, parsed)) {
      return parsed;
    }
    return TemporalSlow<FORM>(value, size, out);
  }

  template<typename T>
  [[gnu::always_inline]] static TextParsed Temporal(const char* value,
                                                    idx_t size, bool strict,
                                                    T& out) {
    if constexpr (std::is_same_v<T, dtime_tz_t>) {
      idx_t pos;
      bool has_offset;
      return duckdb::Time::TryConvertTimeTZ(value, size, pos, out, has_offset,
                                            strict)
               ? Parsed(size)
               : Failed(TextFailure::SYNTAX, pos);
    } else if constexpr (TemporalCast::IS_TIMESTAMP_WITH_ZONE<T>) {
      return ReadTimestamp(value, size, strict, out);
    } else {
      TextParsed parsed;
      if (FastTemporal(value, size, out, parsed)) {
        return parsed;
      }
      return WithDuckDBForm(strict, [&](auto form) {
        return TemporalSlow<decltype(form)>(value, size, out);
      });
    }
  }

  template<typename FORM>
  static idx_t BlobCapacity(const char* value, idx_t size) {
    if constexpr (POSTGRES_FORM<FORM>) {
      if (PostgresHexBlob(value, size)) {
        return (size - 2) / 2;
      }
    }
    return size;
  }

  template<typename FORM>
  static TextParsed BlobSize(const char* value, idx_t size, idx_t& bytes) {
    return BlobScan<FORM, false>(value, size, nullptr, bytes);
  }

  template<typename FORM>
  static TextParsed Blob(const char* value, idx_t size, char* out,
                         idx_t& bytes) {
    if constexpr (POSTGRES_FORM<FORM>) {
      return PostgresHexBlob(value, size) ? HexBlob(value, 2, size, out, bytes)
                                          : EscapeBlob(value, size, out, bytes);
    } else {
      return BlobScan<FORM, true>(value, size, out, bytes);
    }
  }

  static TextParsed HexBlob(const char* value, idx_t pos, idx_t size, char* out,
                            idx_t& bytes) {
    idx_t written = 0;
    while (pos < size) {
      const char c = value[pos];
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
        pos++;
        continue;
      }
      if (!absl::IsHexDigit(c)) {
        return Failed(TextFailure::HEX_DIGIT, pos);
      }
      if (pos + 1 == size) {
        return Failed(TextFailure::ODD_DIGITS, pos);
      }
      if (!absl::IsHexDigit(value[pos + 1])) {
        return Failed(TextFailure::HEX_DIGIT, pos + 1);
      }
      out[written++] = static_cast<char>(absl::HexDigitValue(c) << 4 |
                                         absl::HexDigitValue(value[pos + 1]));
      pos += 2;
    }
    bytes = written;
    return Parsed(size);
  }

  static TextParsed EscapeBlob(const char* value, idx_t size, char* out,
                               idx_t& bytes) {
    idx_t written = 0;
    for (idx_t i = 0; i < size;) {
      const auto* slash =
        static_cast<const char*>(memchr(value + i, '\\', size - i));
      const idx_t next = slash ? static_cast<idx_t>(slash - value) : size;
      memcpy(out + written, value + i, next - i);
      written += next - i;
      i = next;
      if (i == size) {
        break;
      }
      if (i + 1 < size && value[i + 1] == '\\') {
        out[written++] = '\\';
        i += 2;
        continue;
      }
      if (i + 3 >= size || !Blob::OctalDigit(value[i + 1], '3') ||
          !Blob::OctalDigit(value[i + 2], '7') ||
          !Blob::OctalDigit(value[i + 3], '7')) {
        return Failed(TextFailure::ESCAPE, i);
      }
      out[written++] =
        static_cast<char>(((value[i + 1] - '0') << 6) |
                          ((value[i + 2] - '0') << 3) | (value[i + 3] - '0'));
      i += 4;
    }
    bytes = written;
    return Parsed(size);
  }

 private:
  template<typename OP, bool NEGATIVE, bool EXPONENT, typename STATE>
  static bool ScanNumberDigits(const char* buf, idx_t len, char separator,
                               STATE& state) {
    const idx_t start_pos = NEGATIVE || *buf == '+' ? 1 : 0;
    idx_t pos = start_pos;
    while (pos < len) {
      if (!absl::ascii_isdigit(buf[pos])) {
        if (buf[pos] == separator) {
          if constexpr (!EXPONENT) {
            return false;
          } else {
            const bool number_before_period = pos > start_pos;
            pos++;
            const idx_t start_digit = pos;
            while (pos < len && absl::ascii_isdigit(buf[pos])) {
              if (!OP::template HandleDecimal<STATE, NEGATIVE>(
                    state, static_cast<uint8_t>(buf[pos] - '0'))) {
                return false;
              }
              pos++;
              if (pos != len && buf[pos] == '_') {
                pos++;
                if (pos == len || !absl::ascii_isdigit(buf[pos])) {
                  return false;
                }
              }
            }
            if (!number_before_period && pos == start_digit) {
              return false;
            }
            if (pos >= len) {
              break;
            }
          }
        }
        if (absl::ascii_isspace(buf[pos])) {
          if (pos == start_pos) {
            return false;
          }
          while (++pos < len) {
            if (!absl::ascii_isspace(buf[pos])) {
              return false;
            }
          }
          break;
        }
        if constexpr (EXPONENT) {
          if (buf[pos] == 'e' || buf[pos] == 'E') {
            if (pos == start_pos || ++pos >= len) {
              return false;
            }
            ExponentState exponent;
            const char* digits = buf + pos;
            const idx_t count = len - pos;
            const bool scanned =
              *digits == '-' ? ScanNumberDigits<ExponentDigits, true, false>(
                                 digits, count, separator, exponent)
                             : ScanNumberDigits<ExponentDigits, false, false>(
                                 digits, count, separator, exponent);
            return scanned && OP::template HandleExponent<STATE, NEGATIVE>(
                                state, exponent.result);
          }
        }
        return false;
      }
      if (!OP::template HandleDigit<STATE, NEGATIVE>(
            state, static_cast<uint8_t>(buf[pos++] - '0'))) {
        return false;
      }
      if (pos != len && buf[pos] == '_') {
        pos++;
        if (pos == len || !absl::ascii_isdigit(buf[pos])) {
          return false;
        }
      }
    }
    return OP::template Finalize<STATE, NEGATIVE>(state) && pos > start_pos;
  }

 public:
  static TextParsed TimeFailure(std::string_view text) {
    return Failed(
      duckdb::Time::ConversionErrcode(text) == ERRCODE_DATETIME_FIELD_OVERFLOW
        ? TextFailure::RANGE
        : TextFailure::SYNTAX,
      text.size());
  }

  template<typename OP, typename STATE>
  static bool ScanNumberText(const char* buf, idx_t len, char separator,
                             bool is_signed, STATE& state) {
    while (len > 0 && absl::ascii_isspace(*buf)) {
      buf++;
      len--;
    }
    if (len == 0) {
      return false;
    }
    if (*buf != '-') {
      return ScanNumberDigits<OP, false, true>(buf, len, separator, state);
    }
    if (!is_signed) {
      for (idx_t pos = 1; pos < len; pos++) {
        if (buf[pos] != '0') {
          return false;
        }
      }
    }
    return ScanNumberDigits<OP, true, true>(buf, len, separator, state);
  }

 private:
  template<typename STORE, bool NEGATIVE>
  static bool AppendDigit(STORE& value, uint8_t digit) {
    if constexpr (NEGATIVE) {
      if (value < (NumericLimits<STORE>::Minimum() + digit) / 10) [[unlikely]] {
        return false;
      }
      value = UnsafeNumericCast<STORE>(value * 10 - digit);
    } else {
      if (value > (NumericLimits<STORE>::Maximum() - digit) / 10) [[unlikely]] {
        return false;
      }
      value = UnsafeNumericCast<STORE>(value * 10 + digit);
    }
    return true;
  }

  struct ExponentState {
    int16_t result = 0;
  };

  struct ExponentDigits {
    template<typename S, bool NEGATIVE>
    static bool HandleDigit(S& state, uint8_t digit) {
      return AppendDigit<int16_t, NEGATIVE>(state.result, digit);
    }
    template<typename S, bool NEGATIVE>
    static bool HandleDecimal(S& state, uint8_t digit) {
      return false;
    }
    template<typename S, bool NEGATIVE>
    static bool Finalize(S& state) {
      return true;
    }
  };

  struct DecimalSyntaxState {};

  struct DecimalSyntaxDigits {
    template<typename S, bool NEGATIVE>
    static bool HandleDigit(S& state, uint8_t digit) {
      return true;
    }
    template<typename S, bool NEGATIVE>
    static bool HandleDecimal(S& state, uint8_t digit) {
      return true;
    }
    template<typename S, bool NEGATIVE>
    static bool HandleExponent(S& state, int16_t exponent) {
      return true;
    }
    template<typename S, bool NEGATIVE>
    static bool Finalize(S& state) {
      return true;
    }
  };

  template<typename T>
  struct DecimalState {
    using StoreType = T;
    StoreType result = 0;
    uint8_t width;
    uint8_t scale;
    uint8_t digit_count = 0;
    bool cut = false;
    bool cut_rounds = false;
    int64_t decimal_count = 0;
  };

  struct DecimalDigits {
    template<typename S, bool NEGATIVE>
    static bool HandleDigit(S& state, uint8_t digit) {
      state.decimal_count -= !KeepDigit<S, NEGATIVE>(state, digit);
      return true;
    }

    template<typename S, bool NEGATIVE>
    static bool HandleDecimal(S& state, uint8_t digit) {
      state.decimal_count += KeepDigit<S, NEGATIVE>(state, digit);
      return true;
    }

    template<typename S, bool NEGATIVE>
    static bool HandleExponent(S& state, int64_t exponent) {
      const auto shift = state.scale - state.decimal_count + exponent;
      if (shift > 0) {
        if (state.result == 0) {
          return true;
        }
        if (shift >= state.width ||
            !FitsDigits<S, NEGATIVE>(state, state.width - shift)) {
          return false;
        }
        state.result *= kPowersOfTen<typename S::StoreType>[shift];
        return true;
      }
      if (shift == 0 ? state.cut_rounds
                     : DropDigits<S, NEGATIVE>(state, -shift)) {
        state.result += NEGATIVE ? -1 : 1;
      }
      return FitsDigits<S, NEGATIVE>(state, state.width);
    }

    template<typename S, bool NEGATIVE>
    static bool Finalize(S& state) {
      return HandleExponent<S, NEGATIVE>(state, 0);
    }

   private:
    template<typename S, bool NEGATIVE>
    static bool FitsDigits(const S& state, int64_t count) {
      const auto limit = kPowersOfTen<typename S::StoreType>[count];
      return NEGATIVE ? state.result > -limit : state.result < limit;
    }

    template<typename S, bool NEGATIVE>
    static bool KeepDigit(S& state, uint8_t digit) {
      if (state.digit_count == state.width) {
        if (!state.cut) {
          state.cut = true;
          state.cut_rounds = digit >= 5;
        }
        return false;
      }
      if constexpr (NEGATIVE) {
        state.result = state.result * 10 - digit;
      } else {
        state.result = state.result * 10 + digit;
      }
      state.digit_count += state.result != 0;
      return true;
    }

    template<typename S, bool NEGATIVE>
    static bool DropDigits(S& state, int64_t count) {
      if (count > state.width) {
        state.result = 0;
        return false;
      }
      using T = typename S::StoreType;
      const auto power = kPowersOfTen<T>[count];
      const auto half = kHalfPowersOfTen<T>[count];
      const T quotient = state.result / power;
      const T dropped = state.result - quotient * power;
      state.result = quotient;
      return NEGATIVE ? dropped <= -half : dropped >= half;
    }
  };

  static TextParsed Parsed(idx_t size) { return {TextFailure::NONE, size}; }

  static TextParsed Failed(TextFailure failure, idx_t position) {
    return {failure, position};
  }

  [[gnu::always_inline]] static bool LeadingZero(const char* value,
                                                 idx_t size) {
    return size > 1 && value[0] == '0' && absl::ascii_isdigit(value[1]);
  }

  static uint64_t DigitIn(char c, uint64_t base) {
    const auto lower = static_cast<uint8_t>(c | 0x20);
    const uint64_t digit =
      absl::ascii_isdigit(c)         ? static_cast<uint64_t>(c - '0')
      : lower >= 'a' && lower <= 'f' ? static_cast<uint64_t>(lower - 'a' + 10)
                                     : base;
    return digit < base ? digit : base;
  }

  template<typename T>
  using IntegerMagnitude =
    std::conditional_t<WIDE_INTEGER<T>, unsigned __int128, uint64_t>;

  template<typename T>
  static IntegerMagnitude<T> IntegerBound(bool negative) {
    using M = IntegerMagnitude<T>;
    M maximum;
    if constexpr (std::is_same_v<T, hugeint_t>) {
      maximum = (M(1) << 127) - 1;
    } else if constexpr (std::is_same_v<T, uhugeint_t>) {
      maximum = ~M(0);
    } else {
      maximum = static_cast<M>(NumericLimits<T>::Maximum());
    }
    if (!negative) {
      return maximum;
    }
    return SIGNED_INTEGER<T> ? maximum + 1 : M(0);
  }

  template<typename T>
  static void StoreInteger(IntegerMagnitude<T> magnitude, bool negative,
                           T& out) {
    const auto value =
      negative ? IntegerMagnitude<T>(0) - magnitude : magnitude;
    if constexpr (std::is_same_v<T, hugeint_t>) {
      out = hugeint_t(static_cast<int64_t>(static_cast<uint64_t>(value >> 64)),
                      static_cast<uint64_t>(value));
    } else if constexpr (std::is_same_v<T, uhugeint_t>) {
      out = uhugeint_t(static_cast<uint64_t>(value >> 64),
                       static_cast<uint64_t>(value));
    } else {
      out = static_cast<T>(value);
    }
  }

  template<typename FORM, typename T, bool PREFIX>
  [[gnu::noinline]] static TextParsed IntegerSlow(const char* value, idx_t size,
                                                  T& out) {
    constexpr bool POSTGRES = POSTGRES_FORM<FORM>;
    constexpr bool STRICT = STRICT_FORM<FORM>;
    using M = IntegerMagnitude<T>;
    const char* const end = value + size;
    const char* ptr = value;
    while (ptr != end && absl::ascii_isspace(*ptr)) {
      ptr++;
    }
    if (ptr == end) {
      return Failed(TextFailure::SYNTAX, size);
    }
    const bool sign = *ptr == '-' || *ptr == '+';
    const bool negative = *ptr == '-';
    if (sign) {
      if (STRICT && !negative) {
        return Failed(TextFailure::SYNTAX, ptr - value);
      }
      ptr++;
    }
    if constexpr (!POSTGRES && !SIGNED_INTEGER<T>) {
      if (negative) {
        const char* const zeros = ptr;
        while (ptr != end && *ptr == '0') {
          ptr++;
        }
        if (ptr != end || ptr == zeros) {
          return Failed(ptr != end && absl::ascii_isdigit(*ptr)
                          ? TextFailure::RANGE
                          : TextFailure::SYNTAX,
                        ptr - value);
        }
        out = T(0);
        return Parsed(size);
      }
    }
    uint64_t base = 10;
    if (!PREFIX && (!STRICT || !sign) && end - ptr > 1 && ptr[0] == '0') {
      const char kind = static_cast<char>(ptr[1] | 0x20);
      if (kind == 'x') {
        base = 16;
      } else if (kind == 'b') {
        base = 2;
      } else if (!STRICT && kind == 'o') {
        base = 8;
      } else if (STRICT && absl::ascii_isdigit(ptr[1])) {
        return Failed(TextFailure::SYNTAX, ptr + 1 - value);
      }
      if (base != 10) {
        ptr += 2;
      }
    }
    const M bound = IntegerBound<T>(negative);
    const char* const first = ptr;
    M magnitude = 0;
    while (ptr != end) {
      const uint64_t digit = DigitIn(*ptr, base);
      if (digit != base) {
        if (__builtin_mul_overflow(magnitude, base, &magnitude) ||
            __builtin_add_overflow(magnitude, digit, &magnitude) ||
            magnitude > bound) {
          if constexpr (PREFIX) {
            while (ptr != end && absl::ascii_isdigit(*ptr)) {
              ptr++;
            }
          } else if constexpr (!POSTGRES && !STRICT) {
            if (base == 10 && HasFraction(ptr, end)) {
              return IntegerWithFraction<T>(value, size, out);
            }
          }
          return Failed(TextFailure::RANGE, ptr - value);
        }
        ptr++;
        continue;
      }
      if (!PREFIX && *ptr == '_' && (ptr != first || (!STRICT && base != 10)) &&
          (!STRICT || base != 10)) {
        ptr++;
        if (ptr == end || DigitIn(*ptr, base) == base) {
          return Failed(TextFailure::SYNTAX, ptr - value);
        }
        continue;
      }
      break;
    }
    if constexpr (!POSTGRES) {
      if (base == 10 && ptr != end && (*ptr == '.' || (*ptr | 0x20) == 'e')) {
        if constexpr (STRICT) {
          return Failed(TextFailure::SYNTAX, ptr - value);
        } else {
          return IntegerWithFraction<T>(value, size, out);
        }
      }
    }
    if (ptr == first) {
      return Failed(TextFailure::SYNTAX, ptr - value);
    }
    if constexpr (PREFIX) {
      StoreInteger<T>(magnitude, negative, out);
      return Parsed(ptr - value);
    } else {
      if (!STRICT || base == 10) {
        while (ptr != end && absl::ascii_isspace(*ptr)) {
          ptr++;
        }
      }
      if (ptr != end) {
        return Failed(TextFailure::SYNTAX, ptr - value);
      }
      StoreInteger<T>(magnitude, negative, out);
      return Parsed(size);
    }
  }

  static bool HasFraction(const char* ptr, const char* end) {
    for (; ptr != end; ptr++) {
      if (*ptr == '.' || (*ptr | 0x20) == 'e') {
        return true;
      }
    }
    return false;
  }

  template<typename T>
  struct IntegerFractionState {
    using Result = T;
    using Store =
      std::conditional_t<WIDE_INTEGER<T> || std::is_same_v<T, uint64_t>, T,
                         int64_t>;
    using M = IntegerMagnitude<T>;
    static constexpr idx_t DIGITS = WIDE_INTEGER<T>
                                      ? NumericLimits<uhugeint_t>::Digits()
                                      : NumericLimits<uint64_t>::Digits();
    static constexpr uint8_t NO_DIGIT = 10;
    static constexpr std::array<M, DIGITS> POWERS = [] {
      std::array<M, DIGITS> powers{};
      M power = 1;
      for (idx_t i = 0; i < DIGITS; i++) {
        powers[i] = power;
        if (i + 1 < DIGITS) {
          power *= 10;
        }
      }
      return powers;
    }();

    static uint8_t DigitAt(M value, idx_t position) {
      return position > DIGITS
               ? 0
               : static_cast<uint8_t>(value / POWERS[position - 1] % 10);
    }
    static M Shift(M value, idx_t places) {
      return places < DIGITS ? value / POWERS[places] : M(0);
    }
    static bool Scale(M& value, idx_t places, M bound) {
      return value == 0 ||
             (places < DIGITS &&
              !__builtin_mul_overflow(value, POWERS[places], &value) &&
              value <= bound);
    }
    static bool Append(M& value, uint8_t digit, M bound) {
      return !__builtin_mul_overflow(value, M(10), &value) &&
             !__builtin_add_overflow(value, M(digit), &value) && value <= bound;
    }

    M integer = 0;
    M fraction = 0;
    idx_t fraction_digits = 0;
    uint8_t dropped = NO_DIGIT;
    bool negative = false;
    bool out_of_range = false;
  };

  struct IntegerFractionDigits {
    template<typename S, bool NEGATIVE>
    static bool HandleDigit(S& state, uint8_t digit) {
      return S::Append(state.integer, digit,
                       IntegerBound<typename S::Store>(NEGATIVE)) ||
             OutOfRange(state);
    }

    template<typename S, bool NEGATIVE>
    static bool HandleDecimal(S& state, uint8_t digit) {
      if (state.dropped != S::NO_DIGIT) {
        return true;
      }
      auto fraction = state.fraction;
      if (!S::Append(fraction, digit,
                     IntegerBound<typename S::Store>(NEGATIVE))) {
        state.dropped = digit;
        return true;
      }
      state.fraction = fraction;
      state.fraction_digits++;
      return true;
    }

    template<typename S, bool NEGATIVE>
    static bool HandleExponent(S& state, int16_t exponent) {
      return Resolve<S, NEGATIVE>(state, exponent) || OutOfRange(state);
    }

    template<typename S, bool NEGATIVE>
    static bool Finalize(S& state) {
      return Resolve<S, NEGATIVE>(state, 0) || OutOfRange(state);
    }

    template<typename S>
    static bool OutOfRange(S& state) {
      state.out_of_range = true;
      return false;
    }

    template<typename S, bool NEGATIVE>
    static bool Resolve(S& state, int32_t exponent) {
      using M = S::M;
      const M store_bound = IntegerBound<typename S::Store>(NEGATIVE);
      M total = state.integer;
      M fraction = 0;
      uint8_t rounding = 0;
      if (exponent < 0) {
        const auto places = static_cast<idx_t>(-exponent);
        rounding = S::DigitAt(total, places);
        total = S::Shift(total, places);
      } else {
        const auto places = static_cast<idx_t>(exponent);
        if (!S::Scale(total, places, store_bound)) {
          return false;
        }
        if (places < state.fraction_digits) {
          const auto dropped = state.fraction_digits - places;
          rounding = S::DigitAt(state.fraction, dropped);
          fraction = S::Shift(state.fraction, dropped);
        } else {
          fraction = state.fraction;
          if (!S::Scale(fraction, places - state.fraction_digits,
                        store_bound)) {
            return false;
          }
          if (state.dropped != S::NO_DIGIT) {
            if (places != state.fraction_digits) {
              return false;
            }
            rounding = state.dropped;
          }
        }
      }
      if (__builtin_add_overflow(total, fraction, &total) ||
          (rounding >= 5 && __builtin_add_overflow(total, M(1), &total)) ||
          total > IntegerBound<typename S::Result>(NEGATIVE)) {
        return false;
      }
      state.integer = total;
      state.negative = NEGATIVE;
      return true;
    }
  };

  template<typename T>
  static TextParsed IntegerWithFraction(const char* value, idx_t size, T& out) {
    IntegerFractionState<T> state;
    if (!ScanNumberText<IntegerFractionDigits>(value, size, '.',
                                               SIGNED_INTEGER<T>, state)) {
      return Failed(
        state.out_of_range ? TextFailure::RANGE : TextFailure::SYNTAX, size);
    }
    StoreInteger<T>(state.integer, state.negative, out);
    return Parsed(size);
  }

  static bool PostgresHexBlob(const char* value, idx_t size) {
    return size >= 2 && value[0] == '\\' && value[1] == 'x';
  }

  template<typename FORM, bool WRITE>
  static TextParsed BlobScan(const char* value, idx_t size, char* out,
                             idx_t& bytes) {
    static_assert(
      !JSON_FORM<FORM> && !POSTGRES_FORM<FORM>,
      "JSON has no blob text, PostgreSQL's has HexBlob and EscapeBlob");
    idx_t written = 0;
    const auto emit = [&](char byte) {
      if constexpr (WRITE) {
        out[written] = byte;
      }
      written++;
    };
    const auto copy = [&](idx_t from, idx_t to) {
      if constexpr (WRITE) {
        memcpy(out + written, value + from, to - from);
      }
      written += to - from;
    };
    const std::string_view text(value, size);
    const auto special = [](const CsvVector& block) {
      return block.Equal('\\') | block.NonAscii();
    };
    for (idx_t i = 0; i < size;) {
      const idx_t next = FindSpecial(text, i, special);
      copy(i, next);
      i = next;
      if (i == size) {
        break;
      }
      const auto byte = static_cast<uint8_t>(value[i]);
      if (byte == '\\') {
        if (i + 3 >= size) {
          return Failed(TextFailure::UNTERMINATED, i);
        }
        if (value[i + 1] != 'x' || !absl::IsHexDigit(value[i + 2]) ||
            !absl::IsHexDigit(value[i + 3])) {
          return Failed(TextFailure::ESCAPE, i);
        }
        emit(static_cast<char>(absl::HexDigitValue(value[i + 2]) << 4 |
                               absl::HexDigitValue(value[i + 3])));
        i += 4;
      } else if (byte <= 127) {
        emit(static_cast<char>(byte));
        i++;
      } else {
        return Failed(TextFailure::NON_ASCII, i);
      }
    }
    bytes = written;
    return Parsed(size);
  }

  template<typename FORM, typename T>
  [[gnu::noinline]] static TextParsed FloatSlow(const char* value, idx_t size,
                                                char separator, T& out) {
    const char* const end = value + size;
    if constexpr (JSON_FORM<FORM>) {
      const auto parsed =
        fast_float::from_chars(value, end, out, fast_float::chars_format::json);
      if (parsed.ptr != end || (parsed.ec != std::errc() &&
                                parsed.ec != std::errc::result_out_of_range)) {
        return Failed(TextFailure::SYNTAX, parsed.ptr - value);
      }
      return Parsed(size);
    } else if constexpr (POSTGRES_FORM<FORM>) {
      const fast_float::parse_options options(
        fast_float::chars_format::general |
          fast_float::chars_format::allow_leading_plus |
          fast_float::chars_format::skip_white_space,
        separator);
      const auto parsed =
        fast_float::from_chars_advanced(value, end, out, options);
      const char* ptr = parsed.ptr;
      if (parsed.ec != std::errc() &&
          parsed.ec != std::errc::result_out_of_range) {
        return Failed(TextFailure::SYNTAX, ptr - value);
      }
      while (ptr != end && absl::ascii_isspace(*ptr)) {
        ptr++;
      }
      if (ptr != end) {
        return Failed(TextFailure::SYNTAX, ptr - value);
      }
      if (parsed.ec == std::errc::result_out_of_range) {
        return Failed(TextFailure::RANGE, parsed.ptr - value);
      }
      return Parsed(size);
    } else {
      constexpr bool STRICT = STRICT_FORM<FORM>;
      const char* ptr = value;
      while (ptr != end && absl::ascii_isspace(*ptr)) {
        ptr++;
      }
      if (ptr == end) {
        return Failed(TextFailure::SYNTAX, size);
      }
      if (*ptr == '+') {
        if constexpr (STRICT) {
          return Failed(TextFailure::SYNTAX, ptr - value);
        } else {
          ptr++;
          if (ptr != end &&
              (*ptr == '+' || *ptr == '-' || absl::ascii_isspace(*ptr))) {
            return Failed(TextFailure::SYNTAX, ptr - value);
          }
        }
      }
      if (STRICT && LeadingZero(ptr, end - ptr)) {
        return Failed(TextFailure::SYNTAX, ptr + 1 - value);
      }
      const fast_float::parse_options options(fast_float::chars_format::general,
                                              separator);
      const auto parsed =
        fast_float::from_chars_advanced(ptr, end, out, options);
      const bool number =
        parsed.ec == std::errc() || parsed.ec == std::errc::result_out_of_range;
      const char* stop = parsed.ptr;
      if (number && !STRICT) {
        while (stop != end && absl::ascii_isspace(*stop)) {
          stop++;
        }
      }
      if (number && stop == end) {
        return Parsed(size);
      }
      if (STRICT || !memchr(ptr, '_', static_cast<size_t>(end - ptr))) {
        return Failed(TextFailure::SYNTAX, stop - value);
      }
      std::string digits;
      digits.reserve(static_cast<size_t>(end - ptr));
      for (auto it = ptr; it != end; it++) {
        if (*it != '_') {
          digits += *it;
          continue;
        }
        if (it == ptr || it + 1 == end || !absl::ascii_isdigit(it[-1]) ||
            !absl::ascii_isdigit(it[1])) {
          return Failed(TextFailure::SYNTAX, it - value);
        }
      }
      const auto stripped =
        FloatSlow<FORM, T>(digits.data(), digits.size(), separator, out);
      return stripped.Ok() ? Parsed(size) : Failed(stripped.failure, size);
    }
  }

  template<typename T>
  [[gnu::noinline]] static TextParsed DecimalSlow(const char* value, idx_t size,
                                                  char separator, uint8_t width,
                                                  uint8_t scale, T& out) {
    DecimalState<T> state;
    state.width = width;
    state.scale = scale;
    if (ScanNumberText<DecimalDigits>(value, size, separator, true, state)) {
      out = state.result;
      return Parsed(size);
    }
    hugeint_t integer;
    const auto limit = kPowersOfTen<hugeint_t>[width - scale];
    if (IntegerSlow<TextForm::Postgres, hugeint_t, false>(value, size, integer)
          .Ok() &&
        integer < limit && integer > -limit) {
      out = Hugeint::Cast<T>(integer * kPowersOfTen<hugeint_t>[scale]);
      return Parsed(size);
    }
    return Failed(DecimalSyntax(value, size, separator) ? TextFailure::RANGE
                                                        : TextFailure::SYNTAX,
                  size);
  }

  static TextParsed DateFailure(DateCastResult result, bool month_range,
                                idx_t position) {
    if (result != DateCastResult::ERROR_RANGE) {
      return Failed(TextFailure::SYNTAX, position);
    }
    return Failed(month_range ? TextFailure::MONTH : TextFailure::RANGE,
                  position);
  }

  template<typename FORM>
  [[gnu::noinline]] static TextParsed TemporalSlow(const char* value,
                                                   idx_t size, date_t& out) {
    constexpr bool STRICT = STRICT_FORM<FORM>;
    idx_t pos = 0;
    bool special = false;
    idx_t length = size;
    bool bc = false;
    duckdb::Date::TryCutEra(value, length, bc);
    bool month_range = false;
    const auto result = duckdb::Date::TryConvertDate(
      value, length, pos, out, special, STRICT, false, &month_range, bc);
    const idx_t date_end = pos;
    if (result == DateCastResult::SUCCESS) {
      while (pos < length && absl::ascii_isspace(value[pos])) {
        pos++;
      }
      if (pos == length) {
        return Parsed(size);
      }
    }
    if (STRICT || result != DateCastResult::SUCCESS) {
      return result == DateCastResult::SUCCESS
               ? Parsed(size)
               : DateFailure(result, month_range, pos);
    }
    timestamp_t timestamp;
    auto timestamp_result = duckdb::Timestamp::TryConvertTimestamp(
      value, size, timestamp, false, nullptr, false, &month_range);
    if (timestamp_result == TimestampCastResult::SUCCESS) {
      return Parsed(size);
    }
    if (timestamp_result == TimestampCastResult::ERROR_RANGE) {
      std::string placeholder = "2000-01-01";
      placeholder.append(value + date_end, size - date_end);
      timestamp_result = duckdb::Timestamp::TryConvertTimestamp(
        placeholder.c_str(), placeholder.size(), timestamp, false, nullptr,
        false);
      if (timestamp_result == TimestampCastResult::SUCCESS) {
        return Parsed(size);
      }
    }
    if (timestamp_result != TimestampCastResult::ERROR_RANGE) {
      return Failed(TextFailure::SYNTAX, date_end);
    }
    return Failed(month_range ? TextFailure::MONTH : TextFailure::RANGE,
                  date_end);
  }

  template<typename FORM, typename T>
    requires TemporalCast::IS_TIME<T>
  [[gnu::noinline]] static TextParsed TemporalSlow(const char* value,
                                                   idx_t size, T& out) {
    constexpr bool NANOS = std::is_same_v<T, dtime_ns_t>;
    idx_t pos = 0;
    int32_t nanos = 0;
    dtime_t micros;
    if constexpr (POSTGRES_FORM<FORM>) {
      dtime_tz_t time;
      bool has_offset = false;
      string_t zone;
      std::optional<timestamp_t> local;
      if (!duckdb::Time::TryConvertTimeTZ(value, size, pos, time, has_offset,
                                          zone, local, true,
                                          NANOS ? &nanos : nullptr)) {
        return TimeFailure({value, size});
      }
      micros = time.time();
    } else if (!duckdb::Time::TryConvertTime(value, size, pos, micros,
                                             STRICT_FORM<FORM>,
                                             NANOS ? &nanos : nullptr)) {
      return Failed(TextFailure::SYNTAX, pos);
    }
    if constexpr (NANOS) {
      out = dtime_ns_t(micros.value * Interval::NANOS_PER_MICRO + nanos);
    } else {
      out = micros;
    }
    return Parsed(size);
  }

  template<typename FORM, typename T>
    requires TemporalCast::IS_TIMESTAMP<T>
  [[gnu::noinline]] static TextParsed TemporalSlow(const char* value,
                                                   idx_t size, T& out) {
    return ReadTimestamp(value, size, TIMESTAMP_STRICT<FORM>, out);
  }

  template<typename T>
  [[gnu::always_inline]] static TextParsed ReadTimestamp(const char* value,
                                                         idx_t size,
                                                         bool strict, T& out) {
    constexpr bool ZONED = TemporalCast::IS_TIMESTAMP_WITH_ZONE<T>;
    constexpr bool NANOS = T::PRECISION == timestamp_ns_t::PRECISION;
    int32_t nanos = 0;
    bool month_range = false;
    timestamp_t micros;
    const auto result = duckdb::Timestamp::TryConvertTimestamp(
      value, size, micros, ZONED, NANOS ? &nanos : nullptr, strict,
      &month_range);
    if (result == TimestampCastResult::SUCCESS ||
        result == TimestampCastResult::STRICT_UTC) [[likely]] {
      bool fits;
      if constexpr (NANOS) {
        timestamp_ns_t instant;
        fits = duckdb::Timestamp::TryFromTimestampNanos(micros, nanos, instant);
        out.value = instant.value;
      } else {
        fits = TemporalCast::Try(micros, out);
      }
      if (!fits) {
        return Failed(TextFailure::RANGE, size);
      }
      return ZONED || result == TimestampCastResult::SUCCESS
               ? Parsed(size)
               : Failed(TextFailure::OFFSET, size);
    }
    if (result == TimestampCastResult::ERROR_RANGE) {
      return Failed(month_range ? TextFailure::MONTH : TextFailure::RANGE,
                    size);
    }
    return Failed(result == TimestampCastResult::ERROR_NON_UTC_TIMEZONE
                    ? TextFailure::OFFSET
                    : TextFailure::SYNTAX,
                  size);
  }
};

}  // namespace duckdb
