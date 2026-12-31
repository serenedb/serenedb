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

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/date/civil_rows.hpp"

namespace irs::civil {

struct ShortYears {
  uint8_t first_of_1900s;
  bool missing_is_1900;
};

struct ReadPlan {
  bool Read(const char* text, duckdb::date_t& out) const;
  bool Read(const char* text, duckdb::timestamp_t& out) const;

  ReadLayout layout;
  uint8_t first_of_1900s = 0;
  bool inlined = false;
  bool has_clock = false;
  bool has_fraction = false;
  bool half_day = false;
  bool ends_in_digit = false;
  bool cuts_longer = false;
};

class ReadPlanner {
 public:
  explicit ReadPlanner(ShortYears years) : _years{years} {}

  bool AddText(char text) { return Add({.text = static_cast<uint8_t>(text)}); }
  bool AddDigits(const DigitRun& run);
  bool AddMeridiem(bool periods);
  void ReadHalfDay() { _half_day = true; }

  size_t Size() const { return _size; }
  std::optional<ReadPlan> Plan(bool inlined) const;

 private:
  struct Place {
    uint8_t fold = 0xFF;
    uint8_t text = 0;
    uint8_t limit = 0;
    uint8_t slot = kNoDigit;
  };

  bool Add(const Place& place);

  std::array<Place, 2 * kSegmentBytes> _places;
  size_t _size = 0;
  uint32_t _slots = 0;
  ShortYears _years;
  bool _half_day = false;
};

class PlansBySize {
 public:
  explicit PlansBySize(bool cuts_longer = false) : _cuts_longer{cuts_longer} {}

  void Add(const ReadPlanner& planner);

  bool Empty() const { return _plans.empty(); }
  const ReadPlan* ForText(size_t size) const { return Find(size, false); }
  const ReadPlan* ForRows(size_t size) const {
    if (_cuts_longer) {
      size = std::min(size, _least + _plans.size() - 1);
    }
    return Find(size, size <= duckdb::string_t::INLINE_LENGTH);
  }

  template<typename T>
    requires requires(const ReadPlan& plan, const char* text, T& out) {
      plan.Read(text, out);
    }
  bool Read(std::string_view text, T& out) const {
    const auto* const plan = ForText(text.size());
    return plan && plan->Read(text.data(), out);
  }

 private:
  const ReadPlan* Find(size_t size, bool inlined) const {
    const size_t at = size - _least;
    return at < _plans.size() && _plans[at][inlined] ? &*_plans[at][inlined]
                                                     : nullptr;
  }

  std::vector<std::array<std::optional<ReadPlan>, 2>> _plans;
  size_t _least = 0;
  bool _cuts_longer;
};

template<size_t kRows>
struct ReadColumns {
  Column<uint64_t, kRows> pairs;
  Column<uint64_t, kRows> fraction_pairs;
  Column<uint32_t, kRows> dates;
  Column<uint32_t, kRows> clocks;
  Column<uint32_t, kRows> seconds;
  Column<uint32_t, kRows> irregular;
  Column<int32_t, kRows> days;
};

class RowReader {
 public:
  static constexpr size_t kMaskRows = duckdb::ValidityMask::BITS_PER_VALUE;

  bool Read(const PlansBySize& plans, const duckdb::UnifiedVectorFormat& input,
            size_t begin, size_t rows);
  void Read(const ReadPlan& plan, std::span<const char* const> texts);

  size_t TextSize() const { return _plan ? _plan->layout.size : 0; }
  std::span<const uint64_t> Irregular() const { return _irregular; }
  bool AnyIrregular() const { return _any_irregular; }

  void Store(int32_t* IRS_RESTRICT days) const;
  void Store(int64_t* IRS_RESTRICT micros);

 private:
  void ReadDates(size_t rows);

  const ReadPlan* _plan = nullptr;
  size_t _rows = 0;
  bool _any_irregular = false;
  std::array<uint64_t, kMaxRows / kMaskRows> _irregular;
  ReadColumns<kMaxRows> _columns;
};

struct KeepMicros {
  void operator()(std::span<int64_t>) const {}
};

template<typename T, typename ReadRow, typename Finish = KeepMicros>
void ReadVector(const duckdb::Vector& source, size_t rows,
                duckdb::Vector& result, const PlansBySize& plans,
                ReadRow&& read_row, Finish&& finish = {}) {
  static constexpr bool kDate = std::is_same_v<T, duckdb::date_t>;
  duckdb::UnifiedVectorFormat input;
  source.ToUnifiedFormat(input);
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input);
  auto* const out = duckdb::FlatVector::GetDataMutable<T>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  validity.CopySel(input.validity, *input.sel, 0, 0, rows);
  RowReader reader;
  for (size_t begin = 0; begin < rows; begin += kMaxRows) {
    const auto count = std::min(kMaxRows, rows - begin);
    if (reader.Read(plans, input, begin, count)) {
      if constexpr (kDate) {
        reader.Store(&out[begin].days);
      } else {
        reader.Store(&out[begin].value);
        finish(std::span{&out[begin].value, count});
      }
    }
    for (size_t at = 0; at < count; at += RowReader::kMaskRows) {
      const auto word = (begin + at) / RowReader::kMaskRows;
      auto rest = reader.Irregular()[at / RowReader::kMaskRows] &
                  validity.GetValidityEntry(word);
      for (; rest != 0; rest &= rest - 1) {
        const size_t row = begin + at + std::countr_zero(rest);
        const auto& text = texts[input.sel->get_index(row)];
        if constexpr (kDate || std::is_same_v<T, duckdb::timestamp_t>) {
          if (text.GetSize() != reader.TextSize() &&
              plans.Read(text.AsView(), out[row])) {
            continue;
          }
        }
        const std::optional<T> value = read_row(text, row);
        if (value) {
          out[row] = *value;
        } else {
          validity.SetInvalid(row);
        }
      }
    }
  }
}

}  // namespace irs::civil
