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
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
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

using RowList = std::array<uint16_t, kMaxRows>;

inline constexpr RowList kAllRows = [] {
  RowList rows;
  std::iota(rows.begin(), rows.end(), uint16_t{0});
  return rows;
}();

class RowWriter {
 public:
  explicit RowWriter(duckdb::ArenaAllocator& heap) : _heap{heap} {}

  template<typename WriteRow>
  void Write(const WritePlan* plan, size_t rows, duckdb::string_t* out,
             WriteRow&& write_row) {
    WriteWalls(plan, micros, rows, out, write_row);
  }

  template<typename WriteRow>
  void WriteGroup(const WritePlan* plan, std::span<const uint16_t> group,
                  duckdb::string_t* out, WriteRow&& write_row) {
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

}  // namespace irs::civil
