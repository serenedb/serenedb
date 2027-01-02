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

#include "server/function/scalar/date/civil_read.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/dynamic_annotations.h>
#include <absl/strings/ascii.h>

#include <iterator>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::civil {
namespace {

constexpr uint8_t kLastDigit = 9;

constexpr size_t FirstSlot(const DigitRun& run) {
  return static_cast<size_t>(run.word) * kDigitsPerWord + run.first;
}

constexpr uint32_t SlotsOf(const DigitRun& run) {
  return ((1U << run.count) - 1) << FirstSlot(run);
}

void SetPair(simd::U8x16& digits, const DigitRun& run, uint8_t number) {
  digits[FirstSlot(run)] = number / 10;
  digits[FirstSlot(run) + 1] = number % 10;
}

template<typename TextOf, size_t kRows>
IRS_FORCE_INLINE inline void ReadTexts(const ReadPlan& plan, TextOf&& text_of,
                                       size_t rows,
                                       ReadColumns<kRows>& columns) {
  Resolve(plan.has_fraction, [&]<bool kFraction> IRS_FORCE_INLINE {
    ReadRows<kFraction>(text_of, rows, plan.layout, columns.pairs.data(),
                        columns.fraction_pairs.data(),
                        columns.irregular.data());
  });
}

template<size_t kRows>
IRS_FORCE_INLINE inline void ReadWords(const ReadPlan& plan, size_t rows,
                                       ReadColumns<kRows>& columns) {
  SplitPairs(columns.pairs.data(), rows, columns.dates.data(),
             columns.clocks.data());
  if (plan.first_of_1900s != 0) {
    MoveTo2000s(columns.dates.data(), rows, plan.first_of_1900s);
  }
  DaysFromWords(columns.dates.data(), rows, columns.days.data(),
                columns.irregular.data());
  if (plan.has_clock) {
    Resolve(plan.half_day, [&]<bool kHalfDay> IRS_FORCE_INLINE {
      SecondsFromWords<kHalfDay>(columns.clocks.data(), rows,
                                 columns.seconds.data(),
                                 columns.irregular.data());
    });
  }
}

template<size_t kRows>
IRS_FORCE_INLINE inline void ReadMicros(const ReadPlan& plan, size_t rows,
                                        ReadColumns<kRows>& columns,
                                        int64_t* IRS_RESTRICT micros) {
  if (!plan.has_clock) {
    std::fill_n(columns.seconds.data(), rows, 0U);
  }
  MicrosFromParts(columns.days.data(), columns.seconds.data(), rows, micros);
  if (plan.has_fraction) {
    AddFractions(columns.fraction_pairs.data(), rows, micros);
  }
}

template<typename Store>
bool ReadText(const ReadPlan* plan, const char* text, Store&& store) {
  if (!plan) {
    return false;
  }
  ReadColumns<1> columns;
  ReadTexts(*plan, [&](size_t) IRS_FORCE_INLINE { return text; }, 1, columns);
  ReadWords(*plan, 1, columns);
  if (columns.irregular[0] != 0) {
    return false;
  }
  store(columns);
  return true;
}

// A text that a plan reads, near the start of the batch
const duckdb::string_t* FindExample(const PlansBySize& plans,
                                    const duckdb::UnifiedVectorFormat& input,
                                    size_t begin, size_t rows) {
  static constexpr size_t kProbedTexts = 16;
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input);
  size_t left = plans.Empty() ? 0 : kProbedTexts;
  for (size_t i = 0; i < rows && left != 0; ++i) {
    const auto row = input.sel->get_index(begin + i);
    if (!input.validity.RowIsValid(row)) {
      continue;
    }
    if (plans.ForRows(texts[row].GetSize())) {
      return texts + row;
    }
    --left;
  }
  return nullptr;
}

bool AllOfSize(std::span<const duckdb::string_t> texts, uint32_t size) {
  bool all = true;
  for (const auto& text : texts) {
    all &= text.GetSize() == size;
  }
  return all;
}

void AllowReadingNulls(const duckdb::string_t* texts,
                       const duckdb::ValidityMask& validity, size_t begin,
                       size_t end) {
  for (size_t row = begin; row < end; ++row) {
    if (!validity.RowIsValid(row)) {
      ABSL_ANNOTATE_MEMORY_IS_INITIALIZED(texts + row, sizeof *texts);
    }
  }
}

const duckdb::string_t* GatherTexts(
  const ReadPlan& plan, const duckdb::string_t& example,
  const duckdb::UnifiedVectorFormat& input, size_t begin, size_t rows,
  std::array<duckdb::string_t, kMaxRows>& gathered) {
  static constexpr std::array<char, 2 * kSegmentBytes> kNoText{};
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input);
  const uint32_t size = plan.layout.size;
  if (!input.sel->IsSet() && (!plan.inlined || rows % 2 == 0)) {
    if (plan.inlined && !plan.cuts_longer) {
      AllowReadingNulls(texts, input.validity, begin, begin + rows);
      return texts + begin;
    }
    if (input.validity.CheckAllValid(begin + rows, begin) &&
        AllOfSize({texts + begin, rows}, size)) {
      return texts + begin;
    }
  }
  const duckdb::string_t no_text{kNoText.data(), size};
  const auto fit = [&](const duckdb::string_t& text) IRS_FORCE_INLINE {
    const bool cut =
      plan.cuts_longer && text.GetSize() > size &&
      !(plan.ends_in_digit && absl::ascii_isdigit(text.GetData()[size]));
    return text.GetSize() == size ? text
           : cut                  ? duckdb::string_t{text.GetData(), size}
                                  : no_text;
  };
  const auto filler = fit(example);
  for (size_t i = 0; i < rows; ++i) {
    const auto row = input.sel->get_index(begin + i);
    gathered[i] = input.validity.RowIsValid(row) ? fit(texts[row]) : filler;
  }
  if (rows % 2 != 0) {
    gathered[rows] = filler;
  }
  return gathered.data();
}

}  // namespace

bool ReadPlanner::Add(const Place& place) {
  if (_size == _places.size()) {
    return false;
  }
  if (place.slot != kNoDigit) {
    if ((_slots >> place.slot & 1) != 0) {
      return false;
    }
    _slots |= 1U << place.slot;
  }
  _places[_size++] = place;
  return true;
}

bool ReadPlanner::AddDigits(const DigitRun& run) {
  if (run.word > Word::kFraction) {
    return false;
  }
  for (size_t i = 0; i < run.count; ++i) {
    if (!Add({
          .text = '0',
          .limit = kLastDigit,
          .slot = static_cast<uint8_t>(FirstSlot(run) + i),
        })) {
      return false;
    }
  }
  return true;
}

bool ReadPlanner::AddMeridiem(bool periods) {
  constexpr uint8_t kIgnoreCase = 0xDF;
  constexpr uint8_t kHalfSlot = 15;
  _half_day = true;
  return Add({
           .fold = kIgnoreCase,
           .text = 'A',
           .limit = 'P' ^ 'A',
           .slot = kHalfSlot,
         }) &&
         (!periods || AddText('.')) &&
         Add({.fold = kIgnoreCase, .text = 'M'}) && (!periods || AddText('.'));
}

std::optional<ReadPlan> ReadPlanner::Plan(bool inlined) const {
  const uint32_t year = _slots & SlotsOf(kFullYear);
  const bool short_year = year == SlotsOf(kShortYear);
  const bool has_fraction = (_slots >> kSegmentBytes) != 0;
  const bool knows_year = year == SlotsOf(kFullYear) || short_year ||
                          (year == 0 && _years.missing_is_1900);
  const bool fits =
    inlined ? _size <= duckdb::string_t::INLINE_LENGTH && !has_fraction
            : _size >= kSegmentBytes / 2;
  if (!knows_year || !fits || (_half_day && (_slots & SlotsOf(kHour)) == 0)) {
    return std::nullopt;
  }
  std::array<uint8_t, 2 * kSegmentBytes> fold;
  std::array<uint8_t, 2 * kSegmentBytes> text;
  std::array<uint8_t, 2 * kSegmentBytes> limit;
  std::array<std::array<uint8_t, 2 * kSegmentBytes>, 2> digits;
  digits[0].fill(kNoDigit);
  digits[1].fill(kNoDigit);
  for (size_t lane = 0; lane < fold.size(); ++lane) {
    const auto at =
      inlined ? PlaceInInlinedText(lane, _size) : PlaceInText(lane, _size);
    const auto place = at ? _places[*at] : Place{};
    fold[lane] = place.fold;
    text[lane] = place.text;
    limit[lane] = place.limit;
    if (place.slot != kNoDigit) {
      const size_t half = lane / kSegmentBytes * kSegmentBytes;
      digits[place.slot / kSegmentBytes][half + place.slot % kSegmentBytes] =
        static_cast<uint8_t>(lane % kSegmentBytes);
    }
  }
  if (inlined) {
    text[0] = text[kSegmentBytes] = static_cast<uint8_t>(_size);
  }
  ReadPlan plan{
    .layout =
      {
        .fold = std::bit_cast<simd::U8x32>(fold),
        .text = std::bit_cast<simd::U8x32>(text),
        .limit = std::bit_cast<simd::U8x32>(limit),
        .digits =
          {
            std::bit_cast<simd::U8x32>(digits[0]),
            std::bit_cast<simd::U8x32>(digits[1]),
          },
        .size = static_cast<uint32_t>(_size),
      },
    .first_of_1900s = short_year ? _years.first_of_1900s : uint8_t{0},
    .inlined = inlined,
    .has_clock = (_slots >> kDigitsPerWord & 0xFF) != 0,
    .has_fraction = has_fraction,
    .half_day = _half_day,
    .ends_in_digit = _size != 0 && _places[_size - 1].limit == kLastDigit,
  };
  if (year != SlotsOf(kFullYear)) {
    SetPair(plan.layout.defaults, kCentury, 19);
  }
  if ((_slots & SlotsOf(kMonth)) == 0) {
    SetPair(plan.layout.defaults, kMonth, 1);
  }
  if ((_slots & SlotsOf(kDayOfMonth)) == 0) {
    SetPair(plan.layout.defaults, kDayOfMonth, 1);
  }
  return plan;
}

void PlansBySize::Add(const ReadPlanner& planner) {
  if (_plans.empty()) {
    _least = planner.Size();
  }
  SDB_ASSERT(planner.Size() == _least + _plans.size());
  auto& plans = _plans.emplace_back();
  for (const bool inlined : {false, true}) {
    plans[inlined] = planner.Plan(inlined);
    if (plans[inlined]) {
      plans[inlined]->cuts_longer = _cuts_longer;
    }
  }
}

bool PlansBySize::Read(std::string_view text, duckdb::date_t& out) const {
  return ReadText(ForText(text.size()), text.data(),
                  [&](const auto& columns)
                    IRS_FORCE_INLINE { out.days = columns.days[0]; });
}

bool PlansBySize::Read(std::string_view text, duckdb::timestamp_t& out) const {
  const auto* const plan = ForText(text.size());
  return ReadText(plan, text.data(), [&](auto& columns) IRS_FORCE_INLINE {
    ReadMicros(*plan, 1, columns, &out.value);
  });
}

bool RowReader::Read(const PlansBySize& plans,
                     const duckdb::UnifiedVectorFormat& input, size_t begin,
                     size_t rows) {
  const auto* const example = FindExample(plans, input, begin, rows);
  _plan = example ? plans.ForRows(example->GetSize()) : nullptr;
  if (!_plan) {
    for (size_t at = 0; at < _irregular.size(); ++at) {
      const size_t first = std::min(at * kMaskRows, rows);
      const size_t count = std::min(kMaskRows, rows - first);
      _irregular[at] = count == 0 ? 0 : ~uint64_t{0} >> (kMaskRows - count);
    }
    return false;
  }
  std::array<duckdb::string_t, kMaxRows> gathered;
  const auto* const texts =
    GatherTexts(*_plan, *example, input, begin, rows, gathered);
  if (_plan->inlined) {
    ReadInlinedRows(texts, rows + rows % 2, _plan->layout,
                    _columns.pairs.data(), _columns.irregular.data());
  } else {
    ReadTexts(
      *_plan,
      [&](size_t row) IRS_FORCE_INLINE { return texts[row].GetPointer(); },
      rows, _columns);
  }
  ReadDates(rows);
  return true;
}

void RowReader::Read(const ReadPlan& plan, std::span<const char* const> texts) {
  _plan = &plan;
  ReadTexts(
    plan, [&](size_t row) IRS_FORCE_INLINE { return texts[row]; }, texts.size(),
    _columns);
  ReadDates(texts.size());
}

void RowReader::ReadDates(size_t rows) {
  _rows = rows;
  ReadWords(*_plan, rows, _columns);
  uint32_t any = 0;
  for (size_t i = 0; i < rows; ++i) {
    any |= _columns.irregular[i];
  }
  _any_irregular = any != 0;
  _irregular.fill(0);
  if (!_any_irregular) {
    return;
  }
  std::fill_n(_columns.irregular.begin() + rows, kMaxRows - rows, 0U);
  for (size_t i = 0; i < rows; i += kRowStep) {
    const auto flags =
      simd::Load<simd::Vec<uint32_t, kRowStep>>(&_columns.irregular[i]);
    _irregular[i / kMaskRows] |= uint64_t{simd::MoveMask(flags != 0)}
                                 << i % kMaskRows;
  }
  for (size_t i = 0; i < rows; ++i) {
    _columns.days[i] = _columns.irregular[i] == 0 ? _columns.days[i] : 0;
  }
}

void RowReader::Store(int32_t* IRS_RESTRICT days) const {
  std::copy_n(_columns.days.data(), _rows, days);
}

void RowReader::Store(int64_t* IRS_RESTRICT micros) {
  ReadMicros(*_plan, _rows, _columns, micros);
  if (!_any_irregular) {
    return;
  }
  const auto irregular = std::span{_columns.irregular}.first(_rows);
  const auto regular = absl::c_find(irregular, 0U) - irregular.begin();
  const int64_t filler = regular == std::ssize(irregular) ? 0 : micros[regular];
  for (size_t i = 0; i < _rows; ++i) {
    micros[i] = irregular[i] == 0 ? micros[i] : filler;
  }
}

}  // namespace irs::civil
