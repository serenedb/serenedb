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
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/key_bits.hpp"
#include "iresearch/utils/sort/key_plan.hpp"
#include "iresearch/utils/sort/key_sorter.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/text_words.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class KeyArrays {
 public:
  struct Source {
    const void* words = nullptr;
    size_t word_bytes = 0;
    const duckdb::string_t* texts = nullptr;
    const uint8_t* nulls = nullptr;
  };

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    VisitOrderedWord(source.word_bytes, [&]<typename Word> {
      use([words = static_cast<const Word*>(source.words)](uint64_t row) {
        return uint64_t{words[row]};
      });
    });
  }

  const duckdb::string_t* Text(const Source& source, uint64_t row) const {
    const bool is_null = source.nulls && source.nulls[row] != 0;
    return is_null ? nullptr : source.texts + row;
  }
};

extern template class ordering::KeySorter<KeyArrays>;

std::span<const ordering::WordRow> SortTexts(
  const duckdb::string_t* texts, ordering::SortBuffer<ordering::WordRow>& rows,
  size_t n);
void SortTextsInPlace(std::span<duckdb::string_t> texts);

void OrderedWords(const duckdb::Vector& values, size_t count, uint64_t* to);

inline uint64_t FlipOf(const duckdb::OrderModifiers& modifiers,
                       duckdb::PhysicalType type) {
  const size_t unused_bits = 64 - 8 * OrderedWordBytes(type);
  return modifiers.order_type == duckdb::OrderType::DESCENDING
           ? ~uint64_t{0} >> unused_bits
           : 0;
}

inline bool NullsFirst(const duckdb::OrderModifiers& modifiers) {
  return modifiers.null_type == duckdb::OrderByNullType::NULLS_FIRST;
}

struct SharedText {
  static constexpr size_t kMost = 256;

  std::string bytes;
  bool has_text = false;

  bool operator==(const SharedText&) const = default;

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

  bool operator==(const KeyRange&) const = default;

  static KeyRange Of(const duckdb::LogicalType& type,
                     const duckdb::OrderModifiers& modifiers,
                     const duckdb::BaseStatistics* statistics = nullptr);

  void Add(const KeyRange& other);
};

struct KeyFootprint {
  uint64_t row_bytes = 0;
  uint64_t text_bytes = 0;
  bool has_text = false;

  void AddColumn(const duckdb::LogicalType& type, uint64_t bytes);
  void AddRows(const KeyFootprint& other);
  uint64_t ArrayBytes(uint64_t rows) const {
    return rows * row_bytes + text_bytes;
  }
  uint64_t SortBytes(uint64_t rows) const;
};

inline constexpr uint32_t kNullRank = 2;

template<typename SourceOf, typename Visit>
void VisitKeyParts(duckdb::PhysicalType type,
                   const duckdb::OrderModifiers& modifiers,
                   const KeyRange& range, const SourceOf& source_of,
                   const Visit& visit) {
  using Part = ordering::KeyPart<std::invoke_result_t<SourceOf, uint32_t>>;
  const size_t words = OrderedWordsOf(type);
  if (words == 0) {
    visit(Part{
      .source = source_of(0),
      .flip = FlipOf(modifiers, type),
      .shared = range.shared.bytes.size(),
      .is_text = true,
      .nulls_first = NullsFirst(modifiers),
    });
    return;
  }
  if (range.has_null && !range.words[0].Empty()) {
    visit(Part{.source = source_of(kNullRank), .range = {0, 1, 1}});
  }
  for (uint32_t part = 0; part < words; ++part) {
    visit(Part{.source = source_of(part), .range = range.words[part]});
  }
}

class KeyColumns {
 public:
  using Parts = std::vector<ordering::KeyPart<KeyArrays::Source>>;

  enum class TextOwner : uint8_t {
    Caller,
    Columns,
  };

  KeyColumns(
    std::span<const duckdb::LogicalType> types,
    std::span<const duckdb::OrderModifiers> modifiers, size_t capacity,
    TextOwner owner,
    duckdb::Allocator& allocator = duckdb::Allocator::DefaultAllocator());

  KeyColumns(const KeyColumns&) = delete;
  KeyColumns& operator=(const KeyColumns&) = delete;

  static constexpr uint64_t kMostSortingBytes = 2 * sizeof(ordering::WordRow);

  static uint64_t ColumnBytes(const duckdb::LogicalType& type);

  void Expect(size_t column, const KeyRange& range);

  void Reserve(size_t rows);
  void MakeRoom(size_t rows) {
    if (rows > _capacity) {
      Reserve(std::max(rows, _capacity + _capacity / 2));
    }
  }
  void Append(const duckdb::DataChunk& keys);
  void Reorder(size_t begin, std::span<const uint32_t> order);
  void DropRows() {
    ShareTexts();
    for (Column& column : _columns) {
      column.shared_rows = 0;
    }
    _rows = 0;
    _heap.Reset();
  }
  void Clear();

  size_t Rows() const { return _rows; }
  std::vector<KeyRange> Ranges();
  void StartWords(std::span<const uint32_t> order, bool streams, uint64_t* to);

  template<typename Visit>
  void VisitParts(Visit visit) const {
    for (size_t i = 0; i < _columns.size(); ++i) {
      const Column& column = _columns[i];
      VisitKeyParts(
        column.type, column.key_modifiers, column.range,
        [&](uint32_t part) { return column.SourceOf(part); },
        [&](const auto& part) { visit(part, i); });
    }
  }
  Parts KeyParts();

  class Sorter {
   public:
    explicit Sorter(KeyColumns& keys,
                    ordering::StopCheck check_stop = ordering::kNeverStops)
      : _buffers{keys._buffers},
        _check_stop{check_stop},
        _sorter{KeyArrays{}, keys.KeyParts(), keys.Rows()} {}

    Sorter(const Sorter&) = delete;
    Sorter& operator=(const Sorter&) = delete;

    template<typename Position>
    bool Sort(size_t begin, size_t end, Position* order) {
      return _sorter.Sort(begin, end, order, _buffers, _check_stop);
    }
    template<typename Row>
    IRS_FORCE_INLINE bool SortFew(size_t begin, size_t n, Row* rows) {
      return _sorter.SortFew(begin, n, rows);
    }

   private:
    ordering::SortBuffers& _buffers;
    const ordering::StopCheck _check_stop;
    ordering::KeySorter<KeyArrays> _sorter;
  };

 private:
  struct Column {
    Column(const duckdb::LogicalType& type, duckdb::OrderModifiers modifiers,
           const duckdb::Allocator& allocator);

    KeyArrays::Source SourceOf(uint32_t part) const {
      if (is_text) {
        return {.texts = texts.data(),
                .nulls = range.has_null ? nulls.data() : nullptr};
      }
      if (part == kNullRank) {
        return {.words = null_ranks.data(), .word_bytes = sizeof(uint8_t)};
      }
      return {.words = words[part].data(), .word_bytes = word_bytes};
    }
    template<typename Word>
    Word* Words(size_t part) {
      return reinterpret_cast<Word*>(words[part].data());
    }
    void Clear();

    duckdb::PhysicalType type;
    duckdb::OrderModifiers modifiers;
    duckdb::OrderModifiers key_modifiers;
    bool is_text;
    bool is_encoded;
    size_t words_per_row;
    size_t word_bytes;
    KeyRange range;
    KeyRange expected;
    std::array<ScratchVector<uint8_t>, 2> words;
    std::array<uint64_t, 2> null_words{};
    ScratchVector<uint8_t> null_ranks;
    ScratchVector<duckdb::string_t> texts;
    ScratchVector<uint8_t> nulls;
    size_t shared_rows = 0;
  };

  void AppendFixed(Column& column, const duckdb::Vector& values, size_t count);
  void AppendText(Column& column, const duckdb::Vector& values, size_t count);
  void ShareTexts();

  std::vector<Column> _columns;
  duckdb::DataChunk _encoded;
  ordering::SortBuffers _buffers;
  duckdb::ArenaAllocator _heap;
  size_t _rows = 0;
  size_t _capacity = 0;
  TextOwner _owner;
};

}  // namespace irs
