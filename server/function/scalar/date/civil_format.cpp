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

#include "server/function/scalar/date/civil_format.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <numeric>

#include "iresearch/types/date.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/helper.hpp"

namespace irs::civil {
namespace {

Segment& OpenSegment(WritePlan& plan) {
  if (plan.segments.empty() || plan.segments.back().names ||
      plan.segments.back().size == kSegmentBytes) {
    plan.segments.emplace_back();
  }
  return plan.segments.back();
}

void MakeInlined(Segment& segment, uint32_t size) {
  const auto prepend = [](simd::U8x16& bytes, uint32_t header) {
    bytes = std::bit_cast<simd::U8x16>(
      std::bit_cast<unsigned __int128>(bytes) << 32 | header);
  };
  prepend(segment.text, size);
  for (auto& digits : segment.digits) {
    prepend(digits, 0x0101'0101U * kNoDigit);
  }
}

}  // namespace

int64_t MicrosWith(const PartValues& values, int32_t value) {
  if (values.word == Word::kClock) {
    constexpr std::array<int64_t, 3> kSeconds{3600, 60, 1};
    return value * kSeconds[values.part] * kMicrosPerSecond;
  }
  if (values.word == Word::kDay) {
    constexpr int32_t kDayBeforeMonday = 3;
    return (kDayBeforeMonday + value) * kMicrosPerDay;
  }
  constexpr int32_t kYear = 2000;
  const auto date = duckdb::Date::FromDate(
    values.part == 1 ? kYear + value : kYear, values.part == 2 ? value : 1,
    values.part == 3 ? value : 1);
  return date.days * kMicrosPerDay;
}

void AddText(WritePlan& plan, std::string_view text) {
  for (const char c : text) {
    auto& segment = OpenSegment(plan);
    segment.text[segment.size++] = static_cast<uint8_t>(c);
    ++plan.size;
  }
}

bool AddDigits(WritePlan& plan, const DigitRun& run) {
  const auto words = std::span{plan.digit_words}.first(plan.digit_word_count);
  const auto index =
    static_cast<size_t>(absl::c_find(words, run.word) - words.begin());
  if (index == words.size()) {
    if (index == plan.digit_words.size()) {
      return false;
    }
    plan.digit_words[plan.digit_word_count++] = run.word;
    plan.words |= Only(run.word);
  }
  for (uint8_t i = 0; i < run.count; ++i) {
    auto& segment = OpenSegment(plan);
    segment.digits[index / 2][segment.size] =
      static_cast<uint8_t>(index % 2 * kDigitsPerWord + run.first + i);
    segment.text[segment.size++] = '0';
    ++plan.size;
  }
  return true;
}

void Finish(WritePlan& plan) {
  if (plan.segments.empty()) {
    plan.segments.emplace_back();
  }
  if (plan.words == 0) {
    plan.words = Only(Word::kClock);
  }
  if (plan.digit_word_count == 0) {
    plan.digit_words[plan.digit_word_count++] =
      static_cast<Word>(std::countr_zero(plan.words));
  }
  absl::c_fill(std::span{plan.digit_words}.subspan(plan.digit_word_count),
               plan.digit_words.front());
  if (plan.tables.empty() && plan.size <= duckdb::string_t::INLINE_LENGTH) {
    MakeInlined(plan.segments.front(), plan.size);
  }
}

void FormatRows(const WritePlan& plan, RowWords& words, Moments& moments,
                size_t rows, duckdb::ArenaAllocator& heap,
                duckdb::string_t* out) {
  const auto rounded = duckdb::AlignValue<size_t, kRowStep>(rows);
  std::fill_n(moments.micros.begin() + rows, rounded - rows,
              moments.micros.front());
  std::fill_n(moments.nanos.begin() + rows, rounded - rows, 0);
  words.Fill(moments, rounded, plan.words);
  WordColumns digits;
  absl::c_transform(plan.digit_words, digits.begin(),
                    [&](Word word) { return words[word]; });
  const bool wide = plan.digit_word_count > 2;
  const bool inlined = plan.size <= duckdb::string_t::INLINE_LENGTH;
  if (plan.tables.empty()) {
    const size_t bytes = inlined ? 0 : rounded * plan.size + kSegmentBytes;
    WriteFixedRows(digits, wide, rounded, plan.segments, plan.size,
                   reinterpret_cast<char*>(heap.Allocate(bytes)), out);
    heap.ShrinkHead(inlined ? 0 : bytes - rows * plan.size);
    return;
  }
  std::array<char, kMaxRows * duckdb::string_t::INLINE_LENGTH + kSegmentBytes>
    inlined_text;
  const size_t bytes = rows * plan.size + kSegmentBytes;
  char* const text = inlined ? inlined_text.data()
                             : reinterpret_cast<char*>(heap.Allocate(bytes));
  std::array<uint32_t, kMaxRows> sizes;
  const char* const end =
    WriteRows(digits, wide, words, rows, plan.segments, text, sizes.data());
  if (!inlined) {
    heap.ShrinkHead(static_cast<size_t>(text + bytes - end));
  }
  const char* begin = text;
  for (size_t i = 0; i < rows; ++i) {
    out[i] = duckdb::string_t{begin, sizes[i]};
    begin += sizes[i];
  }
}

std::optional<int64_t> WallClock::CommonOffset(
  std::span<const int64_t> values) const {
  int64_t first = values.front();
  int64_t last = values.front();
  for (const auto value : values) {
    first = std::min(first, value);
    last = std::max(last, value);
  }
  int64_t offset = 0;
  if (!_lut || first < kFirstMicros + kMicrosPerDay ||
      last > kLastMicros - kMicrosPerDay ||
      !_lut->TryCommonOffset(first - kMicrosPerDay, last + kMicrosPerDay,
                             offset)) {
    return std::nullopt;
  }
  return offset;
}

bool WallClock::ToWalls(std::span<int64_t> instants, int64_t* offsets) const {
  if (const auto offset = CommonOffset(instants)) {
    for (auto& instant : instants) {
      instant += *offset;
    }
    std::fill_n(offsets, instants.size(), *offset);
    return true;
  }
  for (size_t i = 0; i < instants.size(); ++i) {
    offsets[i] = 0;
    if (duckdb::timestamp_t{instants[i]}.IsFinite()) {
      offsets[i] = Offset(instants[i]);
      instants[i] = std::saturating_add(instants[i], offsets[i]);
    }
  }
  return false;
}

size_t TakeIrregular(std::span<int64_t> micros, const WritePlan& plan,
                     RowList& irregular) {
  const auto first = plan.first;
  const auto last = plan.last;
  bool regular = true;
  for (const auto value : micros) {
    regular &= IsWithin(value, first, last);
  }
  if (regular) {
    return 0;
  }
  size_t count = 0;
  for (size_t i = 0; i < micros.size(); ++i) {
    const bool taken = !IsWithin(micros[i], first, last);
    irregular[count] = static_cast<uint16_t>(i);
    count += taken;
    micros[i] = taken ? first : micros[i];
  }
  return count;
}

}  // namespace irs::civil
