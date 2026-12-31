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

#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/function/scalar/date/civil_days.hpp"

namespace irs::civil {

inline constexpr size_t kRowStep = 8;
inline constexpr size_t kMaxRows = 256;
inline constexpr size_t kSegmentBytes = 16;

inline constexpr int64_t kMicrosPerSecond = 1'000'000;

template<typename T, size_t kRows = kMaxRows>
struct alignas(kRows == 1 ? alignof(T) : ABSL_CACHELINE_SIZE) Column
  : std::array<T, kRows> {};

using Words = Column<uint32_t>;

constexpr uint32_t PackWord(uint32_t a, uint32_t b, uint32_t c, uint32_t d) {
  return a | b << 8 | c << 16 | d << 24;
}

constexpr uint32_t WordPart(uint32_t word, uint32_t part) {
  return word >> (8 * part) & 0xFF;
}

constexpr bool IsLeap(uint32_t century, uint32_t year) {
  return ((year ? year : century) & 3) == 0;
}

IRS_FORCE_INLINE inline uint64_t SinceFirstDay(int64_t micros) {
  return static_cast<uint64_t>(micros) + uint64_t{kEpochDay} * kMicrosPerDay;
}

inline void SplitDays(const int64_t* IRS_RESTRICT micros, size_t rows,
                      uint32_t* IRS_RESTRICT days) {
  for (size_t i = 0; i < rows; ++i) {
    days[i] = DayOfMicros(SinceFirstDay(micros[i]));
  }
}

inline void SplitTimes(const int64_t* IRS_RESTRICT micros,
                       const uint32_t* IRS_RESTRICT days, size_t rows,
                       uint32_t* IRS_RESTRICT seconds,
                       uint32_t* IRS_RESTRICT fractions) {
  for (size_t i = 0; i < rows; ++i) {
    const uint64_t time =
      SinceFirstDay(micros[i]) - uint64_t{days[i]} * kMicrosPerDay;
    seconds[i] = FloorDivide(time, double{kMicrosPerSecond});
    fractions[i] = static_cast<uint32_t>(time) -
                   seconds[i] * static_cast<uint32_t>(kMicrosPerSecond);
  }
}

inline void DateWords(const uint32_t* IRS_RESTRICT days, size_t rows,
                      uint32_t* IRS_RESTRICT words) {
  constexpr uint32_t kDaysMarchToDecember = 306;
  for (size_t i = 0; i < rows; ++i) {
    const auto civil = SplitDay(days[i]);
    const uint32_t next_year = civil.day_of_year >= kDaysMarchToDecember;
    const uint32_t next_century = civil.year + next_year == 100;
    words[i] = PackWord(civil.century + next_century,
                        civil.year + next_year - 100 * next_century,
                        civil.Month() - 12 * next_year, civil.Day());
  }
}

inline void ClockWords(const uint32_t* IRS_RESTRICT seconds, size_t rows,
                       uint32_t* IRS_RESTRICT words) {
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t hour = FloorDivide(seconds[i], 3600.0F);
    const uint32_t rest = seconds[i] - hour * 3600;
    const uint32_t minute = rest * 17'477 >> 20;
    const uint32_t hour12 = hour + (hour == 0) * 12 - (hour > 12) * 12;
    words[i] = PackWord(hour, minute, rest - minute * 60, hour12);
  }
}

inline void FractionWords(const uint32_t* IRS_RESTRICT micros, size_t rows,
                          uint32_t* IRS_RESTRICT words) {
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t high = FloorDivide(micros[i], 10'000.0F);
    const uint32_t rest = micros[i] - high * 10'000;
    const uint32_t middle = Hundreds(rest);
    words[i] = PackWord(high, middle, rest - middle * 100, 0);
  }
}

inline void NanoWords(const uint32_t* IRS_RESTRICT nanos, size_t rows,
                      uint32_t* IRS_RESTRICT words) {
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t hundreds = Hundreds(nanos[i]);
    words[i] = PackWord(hundreds, nanos[i] - hundreds * 100, 0, 0);
  }
}

IRS_FORCE_INLINE inline uint32_t DayOfYear(uint32_t date) {
  const uint32_t month = WordPart(date, 2);
  const uint32_t leap = IsLeap(WordPart(date, 0), WordPart(date, 1));
  const uint32_t before =
    month <= 2 ? 31 * (month - 1) : DaysBeforeMonth(month) + 59 + leap;
  return before + WordPart(date, 3);
}

IRS_FORCE_INLINE inline uint32_t IsoWeekday(uint32_t day) {
  return (day + 2) % 7 + 1;
}

inline void DayWords(const uint32_t* IRS_RESTRICT days,
                     const uint32_t* IRS_RESTRICT dates, size_t rows,
                     uint32_t* IRS_RESTRICT words) {
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t day_of_year = DayOfYear(dates[i]);
    const uint32_t hundreds = Hundreds(day_of_year);
    const uint32_t quarter = (WordPart(dates[i], 2) + 2) * 11 >> 5;
    words[i] = PackWord(hundreds, day_of_year - hundreds * 100,
                        IsoWeekday(days[i]), quarter);
  }
}

constexpr uint32_t WholeWeeks(uint32_t days) { return days * 9'363 >> 16; }

inline void YearDayWords(const uint32_t* IRS_RESTRICT days,
                         const uint32_t* IRS_RESTRICT dates, size_t rows,
                         uint32_t* IRS_RESTRICT words) {
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t day_of_year = DayOfYear(dates[i]);
    const uint32_t weekday = IsoWeekday(days[i]);
    words[i] = day_of_year | WholeWeeks(day_of_year + 6 - weekday % 7) << 16 |
               WholeWeeks(day_of_year + 7 - weekday) << 24;
  }
}

IRS_FORCE_INLINE inline uint32_t WeekOfYear(uint32_t date) {
  return WholeWeeks(DayOfYear(date) - 1) + 1;
}

inline void WeekWords(const uint32_t* IRS_RESTRICT days,
                      const uint32_t* IRS_RESTRICT dates, size_t rows,
                      uint32_t* IRS_RESTRICT words) {
  Words thursdays;
  for (size_t i = 0; i < rows; ++i) {
    thursdays[i] = days[i] + 4 - IsoWeekday(days[i]);
  }
  Words iso_dates;
  DateWords(thursdays.data(), rows, iso_dates.data());
  for (size_t i = 0; i < rows; ++i) {
    words[i] = (iso_dates[i] & 0xFFFF) | WeekOfYear(iso_dates[i]) << 16 |
               WeekOfYear(dates[i]) << 24;
  }
}

enum class Word : uint8_t {
  kDate,
  kClock,
  kFraction,
  kNano,
  kDay,
  kYearDay,
  kWeek,
};

inline constexpr size_t kWordKinds = magic_enum::enum_count<Word>();
inline constexpr size_t kDigitsPerWord = 8;

using WordSet = uint8_t;

constexpr WordSet Only(Word word) {
  return static_cast<WordSet>(1U << static_cast<uint8_t>(word));
}

inline constexpr WordSet kTimeOfDay =
  Only(Word::kClock) | Only(Word::kFraction) | Only(Word::kNano);

struct Moments {
  Column<int64_t> micros;
  Column<uint32_t> nanos;
};

struct DigitRun {
  Word word;
  uint8_t first;
  uint8_t count;
};

inline constexpr DigitRun kFullYear{Word::kDate, 0, 4};
inline constexpr DigitRun kCentury{Word::kDate, 0, 2};
inline constexpr DigitRun kShortYear{Word::kDate, 2, 2};
inline constexpr DigitRun kMonth{Word::kDate, 4, 2};
inline constexpr DigitRun kDayOfMonth{Word::kDate, 6, 2};
inline constexpr DigitRun kHour{Word::kClock, 0, 2};
inline constexpr DigitRun kMinute{Word::kClock, 2, 2};
inline constexpr DigitRun kSecond{Word::kClock, 4, 2};

class RowWords {
 public:
  void Fill(Moments& moments, size_t count, WordSet used) {
    const auto rows = duckdb::AlignValue<size_t, kRowStep>(count);
    SDB_ASSERT(count != 0 && rows <= kMaxRows);
    std::fill_n(moments.micros.begin() + count, rows - count,
                moments.micros.front());
    std::fill_n(moments.nanos.begin() + count, rows - count, 0);
    const auto* const micros = moments.micros.data();
    SplitDays(micros, rows, _days.data());
    if (used & ~kTimeOfDay) {
      DateWords(_days.data(), rows, Mutable(Word::kDate));
    }
    if (used & kTimeOfDay) {
      SplitTimes(micros, _days.data(), rows, _seconds.data(),
                 _fractions.data());
      ClockWords(_seconds.data(), rows, Mutable(Word::kClock));
    }
    if (used & Only(Word::kFraction)) {
      FractionWords(_fractions.data(), rows, Mutable(Word::kFraction));
    }
    if (used & Only(Word::kNano)) {
      NanoWords(moments.nanos.data(), rows, Mutable(Word::kNano));
    }
    if (used & Only(Word::kDay)) {
      DayWords(_days.data(), (*this)[Word::kDate], rows, Mutable(Word::kDay));
    }
    if (used & Only(Word::kYearDay)) {
      YearDayWords(_days.data(), (*this)[Word::kDate], rows,
                   Mutable(Word::kYearDay));
    }
    if (used & Only(Word::kWeek)) {
      WeekWords(_days.data(), (*this)[Word::kDate], rows, Mutable(Word::kWeek));
    }
  }

  const uint32_t* operator[](Word word) const {
    return _words[static_cast<size_t>(word)].data();
  }

 private:
  uint32_t* Mutable(Word word) {
    return _words[static_cast<size_t>(word)].data();
  }

  std::array<Words, kWordKinds> _words;
  Words _days;
  Words _seconds;
  Words _fractions;
};

struct Name {
  std::array<char, kSegmentBytes - 1> text{};
  uint8_t size = 0;
};

inline constexpr uint8_t kNoDigit = 0x80;
inline constexpr simd::U8x16 kNoDigits{
  kNoDigit, kNoDigit, kNoDigit, kNoDigit, kNoDigit, kNoDigit,
  kNoDigit, kNoDigit, kNoDigit, kNoDigit, kNoDigit, kNoDigit,
  kNoDigit, kNoDigit, kNoDigit, kNoDigit,
};

struct Segment {
  std::array<simd::U8x16, 2> digits{kNoDigits, kNoDigits};
  simd::U8x16 text{};
  const Name* names = nullptr;
  Word word = Word::kDate;
  uint8_t shift = 0;
  uint16_t mask = 0;
  uint8_t size = 0;
};

using WordColumns = std::array<const uint32_t*, 4>;

namespace detail {

template<bool kHigh, typename V>
IRS_FORCE_INLINE V DigitsOfPairs(const V& pairs) {
  using namespace simd;
  const auto value = std::bit_cast<Vec<uint16_t, sizeof(V) / 2>>(
    ZipInHalves<uint8_t, kHigh>(pairs, V{}));
  const auto tens = value * 103 >> 10;
  return std::bit_cast<V>((value << 8) - tens * 2'559);
}

IRS_FORCE_INLINE inline std::array<simd::U8x32, 4> DigitsOfRows(
  const uint32_t* IRS_RESTRICT low, const uint32_t* IRS_RESTRICT high) {
  using namespace simd;
  const auto a = Load<U8x32>(low);
  const auto b = Load<U8x32>(high);
  const auto first = ZipInHalves<uint32_t, false>(a, b);
  const auto second = ZipInHalves<uint32_t, true>(a, b);
  const std::array rows{
    Halves(DigitsOfPairs<false>(first)),
    Halves(DigitsOfPairs<true>(first)),
    Halves(DigitsOfPairs<false>(second)),
    Halves(DigitsOfPairs<true>(second)),
  };
  return {Join(rows[0][0], rows[1][0]), Join(rows[2][0], rows[3][0]),
          Join(rows[0][1], rows[1][1]), Join(rows[2][1], rows[3][1])};
}

inline constexpr simd::U8x16 kPrefixOfText{
  0x80, 0x80, 0x80, 0x80, 0,    1,    2,    3,
  0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
};

IRS_FORCE_INLINE inline simd::U8x16 TextOf(
  const Segment& segment, const std::array<simd::U8x16, 2>& digits, bool wide) {
  auto text = segment.text | simd::Lookup16(digits[0], segment.digits[0]);
  if (wide) {
    text |= simd::Lookup16(digits[1], segment.digits[1]);
  }
  return text;
}

template<bool kWide, bool kInlined>
void WriteFixedRows(const WordColumns& words, size_t rows,
                    std::span<const Segment> segments, uint32_t size,
                    char* IRS_RESTRICT heap,
                    duckdb::string_t* IRS_RESTRICT out) {
  using namespace simd;
  const auto prefix = Join(kPrefixOfText, kPrefixOfText);
  const auto begin = reinterpret_cast<uintptr_t>(heap);
  U64x4 headers{size, begin, size, begin + size};
  const U64x4 step{0, 2 * uint64_t{size}, 0, 2 * uint64_t{size}};
  const auto piece = [&](const Segment& segment, const U8x32& low,
                         const U8x32& high) IRS_FORCE_INLINE {
    auto text =
      Join(segment.text, segment.text) |
      Lookup16PerHalf(low, Join(segment.digits[0], segment.digits[0]));
    if constexpr (kWide) {
      text |= Lookup16PerHalf(high, Join(segment.digits[1], segment.digits[1]));
    }
    return text;
  };
  for (size_t i = 0; i < rows; i += kRowStep) {
    const auto low = DigitsOfRows(words[0] + i, words[1] + i);
    std::array<U8x32, 4> high;
    if constexpr (kWide) {
      high = DigitsOfRows(words[2] + i, words[3] + i);
    }
    for (size_t pair = 0; pair < kRowStep / 2; ++pair) {
      const auto first = piece(segments.front(), low[pair], high[pair]);
      if constexpr (kInlined) {
        Store(out + i + 2 * pair, first);
        continue;
      } else {
        const auto starts = Halves(first);
        Store(heap, starts[0]);
        for (size_t at = 1; at < segments.size(); ++at) {
          const auto next = Halves(piece(segments[at], low[pair], high[pair]));
          Store(heap + at * kSegmentBytes, next[0]);
          Store(heap + size + at * kSegmentBytes, next[1]);
        }
        Store(heap + size, starts[1]);
        heap += 2 * size_t{size};
        Store(out + i + 2 * pair,
              std::bit_cast<U64x4>(Lookup16PerHalf(first, prefix)) | headers);
        headers += step;
      }
    }
  }
}

}  // namespace detail

inline void WriteFixedRows(const WordColumns& words, bool wide, size_t rows,
                           std::span<const Segment> segments, uint32_t size,
                           char* heap, duckdb::string_t* out) {
  const bool inlined = size <= duckdb::string_t::INLINE_LENGTH;
  Resolve(wide, [&]<bool kWide> {
    Resolve(inlined, [&]<bool kInlined> {
      detail::WriteFixedRows<kWide, kInlined>(words, rows, segments, size, heap,
                                              out);
    });
  });
}

IRS_FORCE_INLINE inline simd::U8x16 DigitsOfRow(uint32_t low, uint32_t high) {
  return detail::DigitsOfPairs<false>(
    std::bit_cast<simd::U8x16>(simd::U32x4{low, high, 0, 0}));
}

IRS_FORCE_INLINE inline char* WriteFixedRow(
  const std::array<simd::U8x16, 2>& digits, bool wide,
  std::span<const Segment> segments, uint32_t size, char* heap,
  duckdb::string_t& out) {
  using namespace simd;
  const auto first = detail::TextOf(segments.front(), digits, wide);
  if (size <= duckdb::string_t::INLINE_LENGTH) {
    Store(&out, first);
    return heap;
  }
  Store(heap, first);
  for (size_t at = 1; at < segments.size(); ++at) {
    Store(heap + at * kSegmentBytes,
          detail::TextOf(segments[at], digits, wide));
  }
  Store(&out, std::bit_cast<U64x2>(Lookup16(first, detail::kPrefixOfText)) |
                U64x2{size, reinterpret_cast<uintptr_t>(heap)});
  return heap + size;
}

IRS_FORCE_INLINE inline char* WriteRow(const std::array<simd::U8x16, 2>& digits,
                                       bool wide, const RowWords& words,
                                       size_t row,
                                       std::span<const Segment> segments,
                                       char* out) {
  for (const auto& segment : segments) {
    if (segment.names) {
      const auto& name =
        segment.names[words[segment.word][row] >> segment.shift & segment.mask];
      std::memcpy(out, &name, sizeof name);
      out += name.size;
      continue;
    }
    simd::Store(out, detail::TextOf(segment, digits, wide));
    out += segment.size;
  }
  return out;
}

inline char* WriteRows(const WordColumns& digit_words, bool wide,
                       const RowWords& words, size_t rows,
                       std::span<const Segment> segments, char* heap,
                       uint32_t* IRS_RESTRICT sizes) {
  using namespace simd;
  std::array<std::array<U8x16, kMaxRows>, 2> digits;
  for (size_t vector = 0; vector <= size_t{wide}; ++vector) {
    for (size_t i = 0; i < rows; i += kRowStep) {
      const auto pairs = detail::DigitsOfRows(digit_words[2 * vector] + i,
                                              digit_words[2 * vector + 1] + i);
      Store(digits[vector].data() + i, pairs);
    }
  }
  for (size_t i = 0; i < rows; ++i) {
    const char* const begin = heap;
    heap =
      WriteRow({digits[0][i], digits[1][i]}, wide, words, i, segments, heap);
    sizes[i] = static_cast<uint32_t>(heap - begin);
  }
  return heap;
}

struct ReadLayout {
  simd::U8x32 fold;
  simd::U8x32 text;
  simd::U8x32 limit;
  std::array<simd::U8x32, 2> digits;
  simd::U8x16 defaults;
  uint32_t size = 0;
};

constexpr std::optional<size_t> PlaceInText(size_t lane, size_t size) {
  const size_t part = size < kSegmentBytes ? kSegmentBytes / 2 : kSegmentBytes;
  if (lane >= 2 * part) {
    return std::nullopt;
  }
  return lane < part ? lane : size - 2 * part + lane;
}

constexpr std::optional<size_t> PlaceInInlinedText(size_t lane, size_t size) {
  constexpr size_t kHeader = sizeof(uint32_t);
  const size_t at = lane % kSegmentBytes;
  if (at < kHeader || at >= kHeader + size) {
    return std::nullopt;
  }
  return at - kHeader;
}

namespace detail {

IRS_FORCE_INLINE inline simd::U8x32 LoadText(const char* text, uint32_t size) {
  using namespace simd;
  if (size >= kSegmentBytes) {
    return Join(Load<U8x16>(text), Load<U8x16>(text + size - kSegmentBytes));
  }
  constexpr uint32_t kHalf = kSegmentBytes / 2;
  return Join(std::bit_cast<U8x16>(U64x2{Load<uint64_t>(text),
                                         Load<uint64_t>(text + size - kHalf)}),
              U8x16{});
}

IRS_FORCE_INLINE inline simd::U64x4 TwoDigitNumbers(const simd::U8x32& digits) {
  using namespace simd;
  constexpr I8x32 kWeights = []<size_t... I>(std::index_sequence<I...>) {
    return I8x32{static_cast<int8_t>(I % 2 == 0 ? 10 : 1)...};
  }(std::make_index_sequence<32>{});
  const auto pairs = MulAddPairs<32>(digits & 0x1F, kWeights);
  return std::bit_cast<U64x4>(NarrowInHalves<uint8_t>(pairs, pairs));
}

}  // namespace detail

inline void ReadInlinedRows(const duckdb::string_t* IRS_RESTRICT texts,
                            size_t rows, const ReadLayout& layout,
                            uint64_t* IRS_RESTRICT pairs,
                            uint32_t* IRS_RESTRICT irregular) {
  using namespace simd;
  const auto fold = layout.fold;
  const auto text = layout.text;
  const auto limit = layout.limit;
  const auto digits = layout.digits[0];
  const auto defaults = Join(layout.defaults, layout.defaults);
  for (size_t i = 0; i < rows; i += 2) {
    const auto rest = (Load<U8x32>(texts + i) & fold) ^ text;
    const uint32_t over = MoveMask(rest > limit);
    irregular[i] = over & 0xFFFF;
    irregular[i + 1] = over >> 16;
    const auto numbers =
      detail::TwoDigitNumbers(Lookup16PerHalf(rest, digits) | defaults);
    pairs[i] = numbers[0];
    pairs[i + 1] = numbers[2];
  }
}

template<bool kFraction, typename TextOf>
IRS_FORCE_INLINE inline void ReadRows(TextOf&& text_of, size_t rows,
                                      const ReadLayout& layout,
                                      uint64_t* IRS_RESTRICT pairs,
                                      uint64_t* IRS_RESTRICT more_pairs,
                                      uint32_t* IRS_RESTRICT irregular) {
  using namespace simd;
  const auto fold = layout.fold;
  const auto text = layout.text;
  const auto limit = layout.limit;
  const auto digits = layout.digits;
  const auto defaults = Join(layout.defaults, U8x16{});
  const uint32_t size = layout.size;
  const auto pick = [](const U8x32& from, const U8x32& at) IRS_FORCE_INLINE {
    const auto halves = Halves(Lookup16PerHalf(from, at));
    return halves[0] | halves[1];
  };
  for (size_t i = 0; i < rows; ++i) {
    const auto rest = (detail::LoadText(text_of(i), size) & fold) ^ text;
    irregular[i] = MoveMask(rest > limit);
    const auto fraction = [&] IRS_FORCE_INLINE {
      if constexpr (kFraction) {
        return pick(rest, digits[1]);
      } else {
        return U8x16{};
      }
    }();
    const auto numbers =
      detail::TwoDigitNumbers(Join(pick(rest, digits[0]), fraction) | defaults);
    pairs[i] = numbers[0];
    if constexpr (kFraction) {
      more_pairs[i] = numbers[2];
    }
  }
}

IRS_FORCE_INLINE inline void SplitPairs(const uint64_t* IRS_RESTRICT pairs,
                                        size_t rows, uint32_t* IRS_RESTRICT low,
                                        uint32_t* IRS_RESTRICT high) {
  for (size_t i = 0; i < rows; ++i) {
    low[i] = static_cast<uint32_t>(pairs[i]);
    high[i] = static_cast<uint32_t>(pairs[i] >> 32);
  }
}

IRS_FORCE_INLINE inline void MoveTo2000s(uint32_t* IRS_RESTRICT dates,
                                         size_t rows, uint32_t first_of_1900s) {
  for (size_t i = 0; i < rows; ++i) {
    dates[i] += WordPart(dates[i], 1) < first_of_1900s;
  }
}

IRS_FORCE_INLINE inline void DaysFromWords(const uint32_t* IRS_RESTRICT dates,
                                           size_t rows,
                                           int32_t* IRS_RESTRICT days,
                                           uint32_t* IRS_RESTRICT irregular) {
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t century = WordPart(dates[i], 0);
    const uint32_t year_of_century = WordPart(dates[i], 1);
    const uint32_t month = WordPart(dates[i], 2);
    const uint32_t day = WordPart(dates[i], 3);
    const uint32_t last_day = month == 2 ? 28 + IsLeap(century, year_of_century)
                                         : 30 + ((month + (month >> 3)) & 1);
    const uint32_t early = month <= 2;
    const uint32_t year = century * 100 + year_of_century - early;
    const uint32_t centuries = century - (early & (year_of_century == 0));
    days[i] = static_cast<int32_t>(
      MonthStart(centuries, year, month + 12 * early) + day - 1 - kEpochDay);
    irregular[i] |=
      (month - 1 >= 12) | (day - 1 >= last_day) | ((dates[i] & 0xFFFF) == 0);
  }
}

template<bool kHalfDay>
IRS_FORCE_INLINE inline void SecondsFromWords(
  const uint32_t* IRS_RESTRICT clocks, size_t rows,
  uint32_t* IRS_RESTRICT seconds, uint32_t* IRS_RESTRICT irregular) {
  constexpr uint32_t kAfternoon = 'P' ^ 'A';
  for (size_t i = 0; i < rows; ++i) {
    uint32_t hour = WordPart(clocks[i], 0);
    const uint32_t minute = WordPart(clocks[i], 1);
    const uint32_t second = WordPart(clocks[i], 2);
    uint32_t wrong = (minute >= 60) | (second >= 60);
    if constexpr (kHalfDay) {
      const uint32_t half = WordPart(clocks[i], 3);
      wrong |= (hour - 1 >= 12) | ((half != 0) & (half != kAfternoon));
      hour = hour - (hour == 12) * 12 + (half != 0) * 12;
    } else {
      wrong |= hour >= 24;
    }
    seconds[i] = hour * 3600 + minute * 60 + second;
    irregular[i] |= wrong;
  }
}

IRS_FORCE_INLINE inline void MicrosFromParts(
  const int32_t* IRS_RESTRICT days, const uint32_t* IRS_RESTRICT seconds,
  size_t rows, int64_t* IRS_RESTRICT micros) {
  for (size_t i = 0; i < rows; ++i) {
    micros[i] =
      int64_t{days[i]} * kMicrosPerDay +
      static_cast<int64_t>(uint64_t{seconds[i]} * uint64_t{kMicrosPerSecond});
  }
}

IRS_FORCE_INLINE inline void AddFractions(const uint64_t* IRS_RESTRICT pairs,
                                          size_t rows,
                                          int64_t* IRS_RESTRICT micros) {
  for (size_t i = 0; i < rows; ++i) {
    const auto fraction = static_cast<uint32_t>(pairs[i]);
    micros[i] += WordPart(fraction, 0) * 10'000 + WordPart(fraction, 1) * 100 +
                 WordPart(fraction, 2);
  }
}

}  // namespace irs::civil
