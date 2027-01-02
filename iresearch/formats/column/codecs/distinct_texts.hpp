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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/codecs/narrow_rows.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/sort/text_runs.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

class DistinctTexts {
 public:
  explicit DistinctTexts(const duckdb::LogicalType& type);

  DistinctTexts(const DistinctTexts&) = delete;
  DistinctTexts& operator=(const DistinctTexts&) = delete;

  void Add(const duckdb::Vector& rows, duckdb::idx_t from, duckdb::idx_t count);

  void Clear();

  size_t Rows() const noexcept { return _codes.Size(); }
  void ReadCodes(uint32_t* to) const { _codes.Read(to); }
  std::span<const duckdb::string_t> Texts() const noexcept { return _texts; }
  uint64_t Nulls() const noexcept { return _nulls; }
  uint64_t RowBytes() const noexcept { return _row_bytes; }
  uint64_t TextBytes() const noexcept { return _text_bytes; }
  bool HoldsEnds() const noexcept { return _holds_ends; }

  void Sort(TextRuns::Merged& merged);

  size_t Bytes() const noexcept;
  duckdb::BaseStatistics Stats() const;

 private:
  static constexpr uint32_t kRowsTogether = 128;
  static constexpr size_t kFewestRows = 8192;
  static constexpr size_t kRecent = 2048;
  static constexpr uint64_t kMostMissed = 1024;
  static constexpr uint32_t kUnseen = ~uint32_t{0};
  static constexpr size_t kMostEntries = size_t{1} << 20;
  static constexpr size_t kLeastSlots = 64;

  using Words = std::array<uint64_t, 2>;

  static constexpr Words kNoText{~uint64_t{0}, ~uint64_t{0}};

  struct TextRows {
    uint64_t PlaceOf(uint64_t row) const noexcept {
      return sel ? sel[from + row] : from + row;
    }
    bool IsValid(uint64_t place) const noexcept {
      return validity[place / 64] >> (place % 64) & 1;
    }
    const duckdb::string_t& operator[](uint64_t row) const noexcept {
      return values[PlaceOf(row)];
    }

    const duckdb::string_t* values;
    const duckdb::sel_t* sel;
    const duckdb::validity_t* validity;
    uint64_t from;
  };

  struct Slot {
    uint32_t tag = 0;
    uint32_t code = 0;
  };

  struct Recent {
    Words words;
    uint32_t code;
  };

  struct Entry {
    uint32_t code = kUnseen;
    uint32_t size = 0;
  };

  struct Runs {
    static constexpr uint32_t kNull = 0;
    static constexpr uint32_t kLast = 1;
    static constexpr uint32_t kFirst = 2;

    std::array<uint32_t, kFirst + kRowsTogether> code_of;
    std::array<uint32_t, kRowsTogether + 1> begins;
    std::array<duckdb::string_t, kRowsTogether> fresh;
    std::array<uint32_t, kRowsTogether> fresh_runs;
    std::array<duckdb::hash_t, kRowsTogether> hashes;
  };

  bool KnowsEntries(const duckdb::Vector& rows);
  void ForgetEntries();
  void AddEntries(const duckdb::Vector& rows, duckdb::idx_t from,
                  std::span<uint32_t> codes);
  template<bool kNulls>
  void AddRows(TextRows rows, std::span<uint32_t> codes);
  template<bool kNulls>
  uint32_t SplitBySameBytes(TextRows rows, uint64_t first,
                            std::span<uint32_t> run_of, Runs& runs);
  template<bool kNulls>
  uint32_t SplitByEqualTexts(TextRows rows, uint64_t first,
                             std::span<uint32_t> run_of, Runs& runs);
  static uint32_t TagOf(duckdb::hash_t hash) noexcept {
    return static_cast<uint32_t>(hash >> 32);
  }
  void SizeFor(size_t texts);
  uint32_t CodeOf(const duckdb::string_t& text, uint32_t tag);
  uint32_t LikelyCode(uint32_t tag) const noexcept;
  void CodesOf(std::span<const duckdb::string_t> texts,
               std::span<const duckdb::hash_t> hashes, uint32_t* codes);
  void See(const duckdb::string_t& text);
  void CloseRuns();
  Recent& RecentOf(const Words& words) noexcept;
  uint32_t RecentCode(const duckdb::string_t& text) noexcept;

  duckdb::LogicalType _type;
  NarrowRows<uint32_t> _codes;
  std::vector<duckdb::string_t> _texts;
  std::vector<Slot> _slots;
  unsigned _slot_shift = 32;
  uint32_t _last_code = 0;
  duckdb::ArenaAllocator _bytes;
  TextRuns _runs;
  size_t _unsorted_bytes = 0;
  std::shared_ptr<duckdb::DictionaryEntry> _dictionary;
  std::vector<Entry> _entries;
  std::vector<uint32_t> _seen_entries;
  std::vector<Recent> _recent;
  duckdb::StatsWriter<duckdb::string_t> _stats;
  uint64_t _nulls = 0;
  uint64_t _row_bytes = 0;
  uint64_t _text_bytes = 0;
  uint64_t _found = 0;
  uint64_t _missed = 0;
  const duckdb::string_t* _last = nullptr;
  bool _holds_ends = false;
  bool _looks_at_recent = false;
};

}  // namespace irs::codecs
