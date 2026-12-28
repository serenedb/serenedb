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
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/planner/result_modifier.hpp"

namespace irs {

class KeyedRows {
 public:
  enum class Texts : uint8_t {
    Whole,
    Packed,
  };

  struct Key {
    size_t column;
    bool is_encoded = false;
    bool is_text_word = false;
  };

  KeyedRows(std::span<const duckdb::BoundOrderByNode> orders,
            std::span<const duckdb::LogicalType> input_types,
            std::span<const duckdb::idx_t> projection, Texts texts);

  const std::vector<duckdb::LogicalType>& Types() const { return _types; }
  bool CanHaveNull() const { return _can_have_null; }
  size_t TextWords(size_t column) const { return _text_words[column]; }
  std::span<const Key> Keys() const { return _keys; }

  const std::vector<duckdb::column_t>& Output() const { return _output; }
  const std::vector<duckdb::LogicalType>& OutputTypes() const {
    return _output_types;
  }

  const std::vector<duckdb::LogicalType>& OrderTypes() const {
    return _order_types;
  }
  const std::vector<duckdb::OrderModifiers>& OrderModifiers() const {
    return _order_modifiers;
  }

  const std::vector<duckdb::LogicalType>& KeyTypes() const {
    return _key_types;
  }
  const std::vector<duckdb::OrderModifiers>& KeyModifiers() const {
    return _key_modifiers;
  }
  const std::vector<KeyRange>& KeyRanges() const { return _key_ranges; }
  std::optional<size_t> EncodedOrder(size_t column) const;
  std::optional<size_t> ExactColumn(size_t encoded) const;

  void Initialize(duckdb::Allocator& allocator, duckdb::DataChunk& rows) const;
  void BorrowTexts(duckdb::DataChunk& rows) const;
  void Fill(const duckdb::DataChunk& input, const duckdb::DataChunk& orders,
            duckdb::DataChunk& rows) const;
  std::string SortKeyOf(const duckdb::DataChunk& rows, size_t row) const;

  template<typename ValueOf>
  std::string SortKey(const ValueOf& value_of) const {
    std::string bytes;
    size_t key = 0;
    for (size_t order = 0; order < _order_types.size(); ++order) {
      const Key& first = _keys[key];
      const size_t words = _text_words[first.column];
      key += std::max<size_t>(words, 1);
      duckdb::string_t text;
      const duckdb::const_data_ptr_t value =
        value_of(first.column, words, text);
      if (first.is_encoded) {
        bytes += duckdb::Load<duckdb::string_t>(value).AsView();
      } else {
        duckdb::CreateSortKeyHelpers::AppendSortKey(
          _order_types[order], value, _order_modifiers[order], bytes);
      }
    }
    return bytes;
  }

 private:
  struct Column {
    size_t column;
    size_t from;
  };

  struct Exact {
    size_t column;
    size_t encoded;
  };

  size_t AddColumn(const duckdb::LogicalType& type);
  void AddKey(Key key, const duckdb::LogicalType& type,
              const duckdb::OrderModifiers& modifiers, KeyRange range);

  std::vector<duckdb::LogicalType> _types;
  std::vector<size_t> _text_words;
  std::vector<Column> _inputs;
  std::vector<Column> _computed;
  std::vector<Exact> _exact;
  std::vector<Key> _keys;
  std::vector<duckdb::column_t> _output;
  std::vector<duckdb::LogicalType> _output_types;
  std::vector<duckdb::LogicalType> _order_types;
  std::vector<duckdb::OrderModifiers> _order_modifiers;
  std::vector<duckdb::LogicalType> _key_types;
  std::vector<duckdb::OrderModifiers> _key_modifiers;
  std::vector<KeyRange> _key_ranges;
  bool _can_have_null = false;
};

}  // namespace irs
