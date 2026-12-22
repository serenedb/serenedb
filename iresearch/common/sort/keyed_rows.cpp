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

#include "iresearch/common/sorting/keyed_rows.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <optional>
#include <utility>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/ordering/text_words.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

struct TextWordsAxis : Axis<size_t{1}, size_t{2}, size_t{3}, size_t{4}> {
  static constexpr size_t Of(size_t words) { return words; }
};

size_t WordsOfTexts(const duckdb::BoundOrderByNode& order) {
  const auto* const stats = order.stats.get();
  if (!stats ||
      stats->GetStatsType() != duckdb::StatisticsType::STRING_STATS ||
      !duckdb::StringStats::HasMaxStringLength(*stats)) {
    return 0;
  }
  const size_t words =
    ordering::WordsOfTexts(duckdb::StringStats::MaxStringLength(*stats));
  return words <= TextWordsAxis::kKeys.back() ? words : 0;
}

template<size_t Words>
size_t PackTexts(const duckdb::UnifiedVectorFormat& format, size_t count,
                 duckdb::Vector* columns) {
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  const auto& sel = *format.sel;
  std::array<uint64_t*, Words> to;
  for (size_t word = 0; word < Words; ++word) {
    to[word] = FlatVector::GetDataMutable<uint64_t>(columns[word]);
  }
  size_t longest = 0;
  const auto store = [&](size_t i, const std::array<uint64_t, Words>& words) {
    for (size_t word = 0; word < Words; ++word) {
      to[word][i] = words[word];
    }
  };
  const auto pack = [&](size_t i, const duckdb::string_t& text) {
    longest = std::max<size_t>(longest, text.GetSize());
    store(i, ordering::PackText<Words>(text));
  };
  if (format.validity.CannotHaveNull()) {
    for (size_t i = 0; i < count; ++i) {
      pack(i, texts[sel.get_index(i)]);
    }
    return longest;
  }
  auto& validity = FlatVector::ValidityMutable(columns[0]);
  for (size_t i = 0; i < count; ++i) {
    const auto at = sel.get_index(i);
    if (format.validity.RowIsValid(at)) {
      pack(i, texts[at]);
    } else {
      validity.SetInvalid(i);
      store(i, {});
    }
  }
  return longest;
}

void PackTexts(const duckdb::Vector& texts, size_t count, size_t words,
               duckdb::Vector* columns) {
  duckdb::UnifiedVectorFormat format;
  texts.ToUnifiedFormat(format);
  const size_t longest = Resolve<TextWordsAxis>(words, [&]<size_t Words> {
    return PackTexts<Words>(format, count, columns);
  });
  if (ordering::WordsOfTexts(longest) > words) {
    throw duckdb::InternalException(
      "A sort key has a text of %d bytes, more than its statistics allow",
      longest);
  }
}

constexpr size_t kMostPacked = TextWordsAxis::kKeys.back() * sizeof(uint64_t);

duckdb::string_t UnpackText(const duckdb::Vector* columns, size_t words,
                            size_t row, std::array<char, kMostPacked>& text) {
  uint64_t word = 0;
  for (size_t i = 0; i < words; ++i) {
    word = FlatVector::GetData<uint64_t>(columns[i])[row];
    absl::big_endian::Store64(text.data() + i * sizeof(word), word);
  }
  return {text.data(), static_cast<uint32_t>(word & 0xFF)};
}

}  // namespace

KeyedRows::KeyedRows(std::span<const duckdb::BoundOrderByNode> orders,
                     std::span<const duckdb::LogicalType> input_types,
                     std::span<const duckdb::idx_t> projection, Texts texts) {
  _order_types.reserve(orders.size());
  _order_modifiers.reserve(orders.size());
  std::vector<std::optional<size_t>> column_of(input_types.size());
  const auto add_input = [&](size_t input) {
    const size_t column = AddColumn(input_types[input]);
    _inputs.push_back({.column = column, .from = input});
    column_of[input] = column;
    return column;
  };
  for (size_t i = 0; i < orders.size(); ++i) {
    const auto& order = orders[i];
    const auto& expression = *order.expression;
    const auto& type = expression.GetReturnType();
    const duckdb::OrderModifiers modifiers{order.type, order.null_order};
    const bool has_null = !order.stats || order.stats->CanHaveNull();
    _order_types.push_back(type);
    _order_modifiers.push_back(modifiers);
    if (IsEncodedKey(type)) {
      const size_t column = AddColumn(duckdb::LogicalType::BLOB);
      _computed.push_back({.column = column, .from = i});
      AddKey({.column = column, .is_encoded = true}, duckdb::LogicalType::BLOB,
             {duckdb::OrderType::ASCENDING,
              duckdb::OrderByNullType::NULLS_FIRST},
             {.shared = {.has_text = true}});
      continue;
    }
    std::optional<size_t> input;
    if (expression.GetExpressionType() == duckdb::ExpressionType::BOUND_REF) {
      input = expression.Cast<duckdb::BoundReferenceExpression>().Index();
    }
    std::optional<size_t> column = input ? column_of[*input] : std::nullopt;
    if (!column) {
      const size_t words = texts == Texts::Packed ? WordsOfTexts(order) : 0;
      if (words == 0 && input) {
        column = add_input(*input);
      } else {
        column = AddColumn(words == 0 ? type : duckdb::LogicalType::UBIGINT);
        for (size_t word = 1; word < words; ++word) {
          AddColumn(duckdb::LogicalType::UBIGINT);
        }
        _text_words[*column] = words;
        _computed.push_back({.column = *column, .from = i});
        if (input) {
          column_of[*input] = column;
        }
      }
      _can_have_null |= has_null;
    }
    const size_t words = _text_words[*column];
    if (words == 0) {
      AddKey({.column = *column}, type, modifiers,
             KeyRange::Of(type, modifiers, order.stats.get()));
    }
    for (size_t word = 0; word < words; ++word) {
      const auto& word_type = duckdb::LogicalType::UBIGINT;
      KeyRange range = KeyRange::Of(word_type, modifiers);
      range.has_null = word == 0 && has_null;
      AddKey({.column = *column + word, .is_text_word = true}, word_type,
             modifiers, std::move(range));
    }
  }
  for (const size_t input : projection) {
    if (!column_of[input]) {
      add_input(input);
      _can_have_null = true;
    }
    _output.push_back(*column_of[input]);
    _output_types.push_back(input_types[input]);
  }
}

size_t KeyedRows::AddColumn(const duckdb::LogicalType& type) {
  _types.push_back(type);
  _text_words.push_back(0);
  return _types.size() - 1;
}

void KeyedRows::AddKey(Key key, const duckdb::LogicalType& type,
                       const duckdb::OrderModifiers& modifiers,
                       KeyRange range) {
  _keys.push_back(key);
  _key_types.push_back(type);
  _key_modifiers.push_back(modifiers);
  _key_ranges.push_back(std::move(range));
}

void KeyedRows::Initialize(duckdb::Allocator& allocator,
                           duckdb::DataChunk& rows) const {
  std::vector<bool> is_written(_types.size());
  for (const auto& [column, order] : _computed) {
    const size_t words = _text_words[column];
    std::fill_n(is_written.begin() + static_cast<ptrdiff_t>(column),
                std::max<size_t>(words, 1),
                words != 0 || IsEncodedKey(_order_types[order]));
  }
  rows.Initialize(allocator, _types, is_written);
}

void KeyedRows::Reference(const duckdb::DataChunk& input,
                          const duckdb::DataChunk& orders,
                          duckdb::DataChunk& rows) const {
  const size_t count = input.size();
  rows.Reset();
  for (const auto& [column, from] : _inputs) {
    rows.data[column].Reference(input.data[from]);
  }
  for (const auto& [column, order] : _computed) {
    const auto& values = orders.data[order];
    if (const size_t words = _text_words[column]; words != 0) {
      PackTexts(values, count, words, &rows.data[column]);
    } else if (IsEncodedKey(_order_types[order])) {
      duckdb::CreateSortKeyHelpers::CreateSortKey(
        values, count, _order_modifiers[order], rows.data[column]);
    } else {
      rows.data[column].Reference(values);
    }
  }
  rows.SetChildCardinality(count);
  if (!_can_have_null &&
      absl::c_any_of(rows.data, duckdb::VectorOperations::HasNull)) {
    throw duckdb::InternalException(
      "A sort key has a NULL that its statistics rule out");
  }
}

std::string KeyedRows::SortKeyOf(const duckdb::DataChunk& rows,
                                 size_t row) const {
  std::string bytes;
  std::array<char, kMostPacked> text;
  size_t key = 0;
  for (size_t order = 0; order < _order_types.size(); ++order) {
    const Key& first = _keys[key];
    const auto& values = rows.data[first.column];
    const size_t words = _text_words[first.column];
    key += std::max<size_t>(words, 1);
    if (first.is_encoded) {
      bytes += FlatVector::GetData<duckdb::string_t>(values)[row].AsView();
      continue;
    }
    const auto& type = _order_types[order];
    duckdb::string_t unpacked;
    duckdb::const_data_ptr_t value = nullptr;
    if (FlatVector::Validity(values).RowIsValid(row)) {
      if (words != 0) {
        unpacked = UnpackText(&values, words, row, text);
        value = duckdb::const_data_ptr_cast(&unpacked);
      } else {
        value = FlatVector::GetData(values) +
                row * duckdb::GetTypeIdSize(type.InternalType());
      }
    }
    duckdb::CreateSortKeyHelpers::AppendSortKey(
      type, value, _order_modifiers[order], bytes);
  }
  return bytes;
}

}  // namespace irs
