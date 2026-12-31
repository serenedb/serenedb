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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/date/civil_days.hpp"
#include "server/function/scalar/date/civil_rows.hpp"

namespace irs::civil {

struct WritePlan {
  WritePlan() = default;
  WritePlan(WritePlan&&) = default;
  WritePlan& operator=(WritePlan&&) = default;

  std::vector<Segment> segments;
  std::vector<std::vector<Name>> tables;
  std::array<Word, 4> digit_words{};
  uint8_t digit_word_count = 0;
  WordSet words = 0;
  uint32_t size = 0;
  int64_t first = kFirstMicros;
  int64_t last = kLastMicros;
};

struct PartValues {
  Word word;
  uint8_t part;
  int32_t first;
  int32_t last;
};

class WritePlanner {
 public:
  void AddText(std::string_view text);
  bool AddDigits(const DigitRun& run);

  template<typename WriteName>
  void AddNames(const PartValues& values, WriteName&& write_name) {
    auto& table = _plan.tables.emplace_back(values.last + 1);
    size_t longest = 0;
    for (int32_t value = values.first; value <= values.last; ++value) {
      auto& name = table[value];
      auto* const text = name.text.data();
      const auto size = static_cast<size_t>(write_name(value, text) - text);
      SDB_ASSERT(size <= name.text.size());
      name.size = static_cast<uint8_t>(size);
      longest = std::max(longest, size);
    }
    _plan.segments.push_back({
      .names = table.data(),
      .word = values.word,
      .part = values.part,
    });
    _plan.words |= Only(values.word);
    _plan.size += static_cast<uint32_t>(longest);
  }

  void StartAt(int64_t first) { _plan.first = first; }

  std::optional<WritePlan> Plan() &&;

 private:
  Segment& OpenSegment();

  WritePlan _plan;
};

class PlansByOffset {
 public:
  template<typename MakePlan>
  const WritePlan* Get(int64_t offset, MakePlan&& make_plan) {
    auto it = absl::c_find_if(
      _plans, [&](const OffsetPlan& known) { return known.offset == offset; });
    if (it == _plans.end()) {
      it = _plans.insert(it, {offset, make_plan()});
    }
    return it->plan ? &*it->plan : nullptr;
  }

 private:
  struct OffsetPlan {
    int64_t offset;
    std::optional<WritePlan> plan;
  };

  std::vector<OffsetPlan> _plans;
};

using RowList = std::array<uint16_t, kMaxRows>;

inline constexpr RowList kAllRows = [] {
  RowList rows;
  std::iota(rows.begin(), rows.end(), uint16_t{0});
  return rows;
}();

template<typename Same, typename Write>
void ForEachGroup(std::span<uint16_t> rows, Same&& same, Write&& write) {
  RowList group;
  while (!rows.empty()) {
    const auto first = rows.front();
    size_t size = 0;
    size_t rest = 0;
    for (const auto row : rows) {
      if (same(first, row)) {
        group[size++] = row;
      } else {
        rows[rest++] = row;
      }
    }
    write(std::span<const uint16_t>{group.data(), size});
    rows = rows.first(rest);
  }
}

class RowWriter {
 public:
  explicit RowWriter(duckdb::ArenaAllocator& heap) : _heap{heap} {}

  template<typename WriteRow>
  void Write(const WritePlan* plan, size_t rows, duckdb::string_t* out,
             WriteRow&& write_row) {
    WriteWalls(plan, micros, rows, out, write_row);
  }

  template<typename WriteRow>
  void WriteGroup(const WritePlan* plan, size_t rows,
                  std::span<const uint16_t> group, duckdb::string_t* out,
                  WriteRow&& write_row) {
    if (group.size() == rows) {
      Write(plan, rows, out, write_row);
      return;
    }
    for (size_t i = 0; i < group.size(); ++i) {
      _group_micros[i] = micros[group[i]];
    }
    WriteWalls(plan, _group_micros, group.size(), _group_texts.data(),
               [&](size_t i) { return write_row(group[i]); });
    for (size_t i = 0; i < group.size(); ++i) {
      out[group[i]] = _group_texts[i];
    }
  }

  Column<int64_t> micros;

 private:
  template<typename WriteRow>
  void WriteWalls(const WritePlan* plan, Column<int64_t>& walls, size_t rows,
                  duckdb::string_t* out, WriteRow&& write_row) {
    auto irregular = kAllRows;
    size_t irregular_count = rows;
    if (plan) {
      irregular_count =
        TakeIrregular(*plan, std::span{walls.data(), rows}, irregular);
      WriteRegular(*plan, walls, rows, out);
    }
    for (const auto row : std::span{irregular}.first(irregular_count)) {
      out[row] = write_row(row);
    }
  }

  static size_t TakeIrregular(const WritePlan& plan, std::span<int64_t> walls,
                              RowList& irregular);
  void WriteRegular(const WritePlan& plan, Column<int64_t>& walls, size_t rows,
                    duckdb::string_t* out);

  duckdb::ArenaAllocator& _heap;
  RowWords _words;
  Column<int64_t> _group_micros;
  std::array<duckdb::string_t, kMaxRows> _group_texts;
};

template<typename T>
IRS_FORCE_INLINE inline int64_t MicrosOf(T value) {
  if constexpr (std::is_same_v<T, duckdb::date_t>) {
    return IsDayOfFourDigitYear(value.days) ? value.days * kMicrosPerDay
                                            : kLastMicros + 1;
  } else if constexpr (T::PRECISION == kMicrosPerSecond) {
    return value.value;
  } else {
    return value.IsFinite() ? duckdb::DateTrunc::ToMicros(value).value
                            : value.value;
  }
}

template<typename T, typename WriteBatch>
void WriteVector(const duckdb::Vector& source, size_t rows,
                 duckdb::Vector& result, WriteBatch&& write_batch) {
  static constexpr size_t kMaskRows = duckdb::ValidityMask::BITS_PER_VALUE;
  duckdb::UnifiedVectorFormat input;
  source.ToUnifiedFormat(input);
  const auto* const values = duckdb::UnifiedVectorFormat::GetData<T>(input);
  auto* const out =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  validity.CopySel(input.validity, *input.sel, 0, 0, rows);
  RowWriter writer{duckdb::StringVector::GetStringAllocator(result)};
  const auto write = [&](const T* batch, size_t count,
                         duckdb::string_t* texts) {
    for (size_t i = 0; i < count; ++i) {
      writer.micros[i] = MicrosOf(batch[i]);
    }
    write_batch(writer, batch, count, texts);
  };
  if (validity.CannotHaveNull() && !input.sel->IsSet()) {
    for (size_t begin = 0; begin < rows; begin += kMaxRows) {
      write(values + begin, std::min(kMaxRows, rows - begin), out + begin);
    }
    return;
  }
  std::array<T, kMaxRows> batch;
  std::array<duckdb::string_t, kMaxRows> texts;
  std::array<uint32_t, kMaxRows> batch_rows;
  size_t count = 0;
  const auto flush = [&] {
    write(batch.data(), count, texts.data());
    for (size_t i = 0; i < count; ++i) {
      out[batch_rows[i]] = texts[i];
    }
    count = 0;
  };
  for (size_t begin = 0; begin < rows; begin += kMaskRows) {
    auto valid = validity.GetValidityEntry(begin / kMaskRows);
    if (rows - begin < kMaskRows) {
      valid &= (uint64_t{1} << (rows - begin)) - 1;
    }
    if (count + kMaskRows > kMaxRows) {
      flush();
    }
    for (; valid != 0; valid &= valid - 1) {
      const size_t row = begin + std::countr_zero(valid);
      batch[count] = values[input.sel->get_index(row)];
      batch_rows[count++] = static_cast<uint32_t>(row);
    }
  }
  if (count != 0) {
    flush();
  }
}

}  // namespace irs::civil
