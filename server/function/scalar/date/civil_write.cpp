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

#include "server/function/scalar/date/civil_write.hpp"

#include <absl/algorithm/container.h>

#include <bit>
#include <utility>

#include "iresearch/utils/helper.hpp"

namespace irs::civil {
namespace {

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

size_t FillUp(Moments& times, size_t rows) {
  const auto rounded = duckdb::AlignValue<size_t, kRowStep>(rows);
  std::fill(times.micros.begin() + rows, times.micros.begin() + rounded,
            times.micros.front());
  std::fill(times.nanos.begin() + rows, times.nanos.begin() + rounded, 0);
  return rounded;
}

}  // namespace

Segment& WritePlanner::OpenSegment() {
  if (_plan.segments.empty() || _plan.segments.back().names ||
      _plan.segments.back().size == kSegmentBytes) {
    _plan.segments.emplace_back();
  }
  return _plan.segments.back();
}

void WritePlanner::AddText(std::string_view text) {
  for (const char c : text) {
    auto& segment = OpenSegment();
    segment.text[segment.size++] = static_cast<uint8_t>(c);
    ++_plan.size;
  }
}

bool WritePlanner::AddDigits(const DigitRun& run) {
  const auto words = std::span{_plan.digit_words}.first(_plan.digit_word_count);
  const auto index =
    static_cast<size_t>(absl::c_find(words, run.word) - words.begin());
  if (index == words.size()) {
    if (index == _plan.digit_words.size()) {
      return false;
    }
    _plan.digit_words[_plan.digit_word_count++] = run.word;
    _plan.words |= Only(run.word);
  }
  for (uint8_t i = 0; i < run.count; ++i) {
    auto& segment = OpenSegment();
    segment.digits[index / 2][segment.size] =
      static_cast<uint8_t>(index % 2 * kDigitsPerWord + run.first + i);
    segment.text[segment.size++] = '0';
    ++_plan.size;
  }
  return true;
}

std::optional<WritePlan> WritePlanner::Plan() && {
  if (_plan.segments.empty()) {
    return std::nullopt;
  }
  if (_plan.words == 0) {
    _plan.words = Only(Word::kClock);
  }
  if (_plan.digit_word_count == 0) {
    _plan.digit_words[_plan.digit_word_count++] =
      static_cast<Word>(std::countr_zero(_plan.words));
  }
  absl::c_fill(std::span{_plan.digit_words}.subspan(_plan.digit_word_count),
               _plan.digit_words.front());
  if (_plan.tables.empty() && _plan.size <= duckdb::string_t::INLINE_LENGTH) {
    MakeInlined(_plan.segments.front(), _plan.size);
  }
  return std::move(_plan);
}

size_t RowWriter::TakeIrregular(const WritePlan& plan, std::span<int64_t> walls,
                                RowList& irregular) {
  const auto first = plan.first;
  const auto last = plan.last;
  bool regular = true;
  for (const auto wall : walls) {
    regular &= IsWithin(wall, first, last);
  }
  if (regular) {
    return 0;
  }
  size_t count = 0;
  for (size_t i = 0; i < walls.size(); ++i) {
    const bool taken = !IsWithin(walls[i], first, last);
    irregular[count] = static_cast<uint16_t>(i);
    count += taken;
    walls[i] = taken ? first : walls[i];
  }
  return count;
}

void RowWriter::WriteRegular(const WritePlan& plan, Moments& times, size_t rows,
                             duckdb::string_t* out) {
  const auto rounded = FillUp(times, rows);
  _words.Fill(times, rounded, plan.words);
  WordColumns digits;
  absl::c_transform(plan.digit_words, digits.begin(),
                    [&](Word word) { return _words[word]; });
  const bool wide = plan.IsWide();
  const bool inlined = plan.IsInlined();
  if (plan.tables.empty()) {
    const size_t row_bytes = inlined ? 0 : plan.size;
    const size_t bytes = inlined ? 0 : rounded * row_bytes + kSegmentBytes;
    auto* const text = reinterpret_cast<char*>(_heap.Allocate(bytes));
    const size_t whole = rows / kRowStep * kRowStep;
    WriteFixedRows(digits, wide, whole, plan.segments, plan.size, text, out);
    if (whole != rows) {
      for (auto& word : digits) {
        word += whole;
      }
      std::array<duckdb::string_t, kRowStep> rest;
      WriteFixedRows(digits, wide, kRowStep, plan.segments, plan.size,
                     text + whole * row_bytes, rest.data());
      std::copy_n(rest.begin(), rows - whole, out + whole);
    }
    _heap.ShrinkHead(bytes - rows * row_bytes);
    return;
  }
  std::array<char, kMaxRows * duckdb::string_t::INLINE_LENGTH + kSegmentBytes>
    inlined_text;
  const size_t bytes = rows * plan.size + kSegmentBytes;
  char* const text = inlined ? inlined_text.data()
                             : reinterpret_cast<char*>(_heap.Allocate(bytes));
  std::array<uint32_t, kMaxRows> sizes;
  const char* const end =
    WriteRows(digits, wide, _words, rows, plan.segments, text, sizes.data());
  if (!inlined) {
    _heap.ShrinkHead(static_cast<size_t>(text + bytes - end));
  }
  const char* begin = text;
  for (size_t i = 0; i < rows; ++i) {
    out[i] = duckdb::string_t{begin, sizes[i]};
    begin += sizes[i];
  }
}

void RowWriter::WriteEach(std::span<const WritePlan* const> plans,
                          const RowList& rows, duckdb::string_t* out) {
  if (plans.empty()) {
    return;
  }
  WordSet words = 0;
  size_t fixed_bytes = kSegmentBytes;
  size_t named_bytes = kSegmentBytes;
  for (const auto* const plan : plans) {
    words |= plan->words;
    (plan->tables.empty() ? fixed_bytes : named_bytes) += plan->size;
  }
  _words.Fill(moments, FillUp(moments, plans.size()), words);
  const auto digits_of = [&](const WritePlan& plan, size_t row) {
    const auto digits = [&](size_t vector) {
      return DigitsOfRow(_words[plan.digit_words[2 * vector]][row],
                         _words[plan.digit_words[2 * vector + 1]][row]);
    };
    return std::array{digits(0), plan.IsWide() ? digits(1) : simd::U8x16{}};
  };
  auto* const fixed = reinterpret_cast<char*>(_heap.Allocate(fixed_bytes));
  auto* fixed_end = fixed;
  RowList named;
  size_t named_count = 0;
  for (size_t i = 0; i < plans.size(); ++i) {
    const auto& plan = *plans[i];
    if (!plan.tables.empty()) {
      named[named_count++] = static_cast<uint16_t>(i);
      continue;
    }
    fixed_end = WriteFixedRow(digits_of(plan, i), plan.IsWide(), plan.segments,
                              plan.size, fixed_end, out[rows[i]]);
  }
  _heap.ShrinkHead(static_cast<size_t>(fixed + fixed_bytes - fixed_end));
  auto* const text = reinterpret_cast<char*>(_heap.Allocate(named_bytes));
  auto* end = text;
  std::array<uint32_t, kMaxRows> sizes;
  for (size_t i = 0; i < named_count; ++i) {
    const auto& plan = *plans[named[i]];
    auto* const next = WriteNamedRow(digits_of(plan, named[i]), plan.IsWide(),
                                     _words, named[i], plan.segments, end);
    sizes[i] = static_cast<uint32_t>(next - end);
    end = next;
  }
  _heap.ShrinkHead(static_cast<size_t>(text + named_bytes - end));
  const char* begin = text;
  for (size_t i = 0; i < named_count; ++i) {
    out[rows[named[i]]] = duckdb::string_t{begin, sizes[i]};
    begin += sizes[i];
  }
}

}  // namespace irs::civil
