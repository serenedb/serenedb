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
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/key_bits.hpp"
#include "iresearch/utils/ordering/key_plan.hpp"
#include "iresearch/utils/ordering/position_sort.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/text_words.hpp"

namespace irs {

class KeyArrays {
 public:
  struct Source {
    const uint64_t* words = nullptr;
    const duckdb::string_t* texts = nullptr;
    const uint8_t* nulls = nullptr;
  };

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    use([words = source.words](uint64_t row) { return words[row]; });
  }

  const duckdb::string_t* Text(const Source& source, uint64_t row) const {
    const bool is_null = source.nulls && source.nulls[row] != 0;
    return is_null ? nullptr : source.texts + row;
  }
};

ordering::WordRow* SortRows(const ordering::KeyPlan<KeyArrays>& plan,
                            ordering::WordRow* items, size_t n);
ordering::WordRow* SortTexts(const duckdb::string_t* texts,
                             ordering::WordRow* items, size_t n);
void SortTextsInPlace(std::span<duckdb::string_t> texts);

void OrderedWords(const duckdb::Vector& values, size_t count, uint64_t* to);

inline uint64_t FlipOf(const duckdb::OrderModifiers& modifiers) {
  return modifiers.order_type == duckdb::OrderType::DESCENDING ? ~uint64_t{0}
                                                               : 0;
}

struct SharedText {
  static constexpr size_t kMost = 256;

  std::string bytes;
  bool has_text = false;

  bool Differs() const { return has_text && bytes.empty(); }

  void Clear() {
    bytes.clear();
    has_text = false;
  }

  void Add(std::string_view text) {
    if (std::exchange(has_text, true)) {
      bytes.resize(ordering::SharedBytes(bytes, text, 0,
                                         std::min(bytes.size(), text.size())));
    } else {
      bytes = text.substr(0, kMost);
    }
  }
};

struct KeyRange {
  std::array<ordering::WordRange, 2> words;
  SharedText shared;
  bool has_null = false;

  static KeyRange Of(const duckdb::LogicalType& type,
                     const duckdb::OrderModifiers& modifiers,
                     const duckdb::BaseStatistics* statistics = nullptr);

  void Add(const KeyRange& other);
};

struct SortedKey {
  std::unique_ptr<uint64_t[]> null_ranks;
  std::array<std::unique_ptr<uint64_t[]>, 2> words;
};

class KeyColumns {
 public:
  using Parts = std::vector<ordering::KeyPart<KeyArrays::Source>>;

  enum class TextOwner : uint8_t {
    Caller,
    Columns,
  };

  KeyColumns(std::span<const duckdb::LogicalType> types,
             std::span<const duckdb::OrderModifiers> modifiers, size_t capacity,
             TextOwner owner);

  KeyColumns(const KeyColumns&) = delete;
  KeyColumns& operator=(const KeyColumns&) = delete;

  static constexpr uint64_t kSortingBytes = 2 * sizeof(ordering::WordRow);

  static uint64_t ColumnBytes(const duckdb::LogicalType& type);

  void Expect(size_t column, const KeyRange& range);

  void Append(const duckdb::DataChunk& keys);
  void KeepLast();
  void Clear();

  size_t Rows() const { return _rows; }
  std::vector<KeyRange> Ranges();
  std::vector<SortedKey> SortedKeys(const uint32_t* order);

  template<typename Visit>
  void VisitParts(Visit visit) const {
    for (size_t i = 0; i < _columns.size(); ++i) {
      const Column& column = _columns[i];
      if (column.is_text) {
        visit(
          ordering::KeyPart<KeyArrays::Source>{
            .source = {.texts = column.texts.data(),
                       .nulls =
                         column.has_null ? column.nulls.data() : nullptr},
            .range = {},
            .flip = column.is_encoded ? 0 : column.Flip(),
            .is_text = true,
            .nulls_first = column.NullsFirst(),
          },
          i);
        continue;
      }
      if (column.has_null && column.has_value) {
        visit(
          ordering::KeyPart<KeyArrays::Source>{
            .source = {.words = column.null_ranks.data()}, .range = {0, 1, 1}},
          i);
      }
      for (size_t part = 0; part < column.words_per_row; ++part) {
        visit(
          ordering::KeyPart<KeyArrays::Source>{
            .source = {.words = column.words[part].data()},
            .range = column.ranges[part]},
          i);
      }
    }
  }
  Parts KeyParts();

  class Sorter {
   public:
    explicit Sorter(KeyColumns& keys);

    Sorter(const Sorter&) = delete;
    Sorter& operator=(const Sorter&) = delete;

    template<typename Position>
    bool Sort(size_t begin, size_t end, Position* order) {
      const size_t n = end - begin;
      if (_words) {
        return _words->Sort(begin, end, order, RoomFor(_keys._scratch, 2 * n));
      }
      ordering::WordRow* const items = RoomFor(_keys._items, 2 * n);
      for (size_t i = 0; i < n; ++i) {
        items[i].row = begin + i;
      }
      const ordering::WordRow* const sorted = SortRows(*_plan, items, n);
      bool in_order = true;
      for (size_t i = 0; i < n; ++i) {
        const size_t at = sorted[i].row - begin;
        order[i] = static_cast<Position>(at);
        in_order &= at == i;
      }
      return in_order;
    }

   private:
    KeyColumns& _keys;
    std::optional<ordering::PositionSorter> _words;
    std::optional<ordering::KeyPlan<KeyArrays>> _plan;
  };

 private:
  struct Column {
    Column(const duckdb::LogicalType& type, duckdb::OrderModifiers modifiers);

    uint64_t Flip() const { return FlipOf(modifiers); }
    bool NullsFirst() const {
      return modifiers.null_type == duckdb::OrderByNullType::NULLS_FIRST;
    }

    void Clear();
    void ForgetShared();

    duckdb::PhysicalType type;
    duckdb::OrderModifiers modifiers;
    bool is_text = false;
    bool is_encoded = false;
    bool has_value = false;
    bool has_null = false;
    size_t words_per_row = 0;
    std::array<ScratchVector<uint64_t>, 2> words;
    std::array<ordering::WordRange, 2> ranges;
    std::array<uint64_t, 2> null_words{};
    KeyRange expected;
    ScratchVector<uint64_t> null_ranks;
    ScratchVector<duckdb::string_t> texts;
    ScratchVector<uint8_t> nulls;
    SharedText shared;
    size_t shared_rows = 0;
    std::string kept_text;
  };

  void MakeRoom(size_t rows);
  void AppendFixed(Column& column, const duckdb::Vector& values, size_t count);
  void AppendText(Column& column, const duckdb::Vector& values, size_t count);
  const SharedText& Share(Column& column) const;
  const uint64_t* FirstTextWords();

  std::vector<Column> _columns;
  duckdb::DataChunk _encoded;
  ScratchVector<uint64_t> _scratch;
  ScratchVector<ordering::WordRow> _items;
  duckdb::ArenaAllocator _heap;
  size_t _rows = 0;
  size_t _capacity = 0;
  TextOwner _owner;
  bool _has_text = false;
};

}  // namespace irs
