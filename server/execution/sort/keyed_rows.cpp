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

#include "server/execution/sort/keyed_rows.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <optional>
#include <utility>

#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "iresearch/utils/sort/text_words.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/planner/expression/reference.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

[[noreturn]] void ThrowWrongStatistics(const std::string& key) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("A sort key has ", key,
            ". This likely means that the statistics in your data source are "
            "corrupt.\n* PRAGMA disable_optimizer to disable optimizations "
            "that rely on correct statistics"));
}

struct TextWordsAxis : Axis<size_t{1}, size_t{2}, size_t{3}, size_t{4}> {
  static constexpr size_t Of(size_t words) { return words; }
};

bool MayDecodeInexactly(const duckdb::LogicalType& type) {
  return duckdb::TypeVisitor::Contains(
    type, [](const duckdb::LogicalType& each) {
      const auto physical = each.InternalType();
      return physical == duckdb::PhysicalType::FLOAT ||
             physical == duckdb::PhysicalType::DOUBLE ||
             physical == duckdb::PhysicalType::INTERVAL;
    });
}

size_t WordsOfTexts(const duckdb::BoundOrderByNode& order) {
  const auto* const stats = order.stats.get();
  if (!stats || stats->GetStatsType() != duckdb::StatisticsType::STRING_STATS ||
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
    ThrowWrongStatistics(absl::StrCat(
      "a text of ", longest, " bytes, longer than its statistics allow"));
  }
}

void PutIntoLists(const duckdb::Vector& values, size_t count,
                  duckdb::Vector& lists) {
  duckdb::ListVector::GetChildMutable(lists).Reference(values);
  duckdb::ListVector::SetListSize(lists, count);
  auto* const entries = FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
  for (size_t i = 0; i < count; ++i) {
    entries[i] = {i, 1};
  }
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
    std::optional<size_t> input;
    if (expression.GetExpressionType() == duckdb::ExpressionType::BOUND_REF) {
      input = irs::utils::downCast<duckdb::BoundReferenceExpression>(expression)
                .Index();
    }
    const duckdb::OrderModifiers modifiers{order.type, order.null_order};
    const bool has_null =
      texts == Texts::Whole || !order.stats || order.stats->CanHaveNull();
    _order_types.push_back(type);
    _order_modifiers.push_back(modifiers);
    if (IsEncodedKey(type)) {
      const size_t column = AddColumn(duckdb::LogicalType::BLOB);
      _computed.push_back({.column = column, .from = i});
      AddKey(
        {.column = column, .is_encoded = true}, duckdb::LogicalType::BLOB,
        {duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_FIRST},
        {.shared = {.has_text = true}});
      if (texts == Texts::Packed && input) {
        column_of[*input] = column;
        if (MayDecodeInexactly(type) &&
            absl::c_linear_search(projection, *input)) {
          _exact.push_back(
            {.column = AddColumn(duckdb::LogicalType::LIST(type)),
             .encoded = column});
          _can_have_null = true;
        }
      }
      continue;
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
             KeyRange::Of(type, modifiers));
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

std::optional<size_t> KeyedRows::EncodedOrder(size_t column) const {
  const auto computed = absl::c_find_if(
    _computed, [&](const Column& each) { return each.column == column; });
  return computed != _computed.end() &&
             IsEncodedKey(_order_types[computed->from])
           ? std::optional{computed->from}
           : std::nullopt;
}

size_t KeyedRows::AddColumn(const duckdb::LogicalType& type) {
  _types.push_back(type);
  _text_words.push_back(0);
  return _types.size() - 1;
}

std::optional<size_t> KeyedRows::ExactColumn(size_t encoded) const {
  const auto exact = absl::c_find_if(
    _exact, [&](const Exact& each) { return each.encoded == encoded; });
  return exact != _exact.end() ? std::optional{exact->column} : std::nullopt;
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
  for (const auto& exact : _exact) {
    is_written[exact.column] = true;
  }
  rows.Initialize(allocator, _types, is_written);
}

void KeyedRows::BorrowTexts(duckdb::DataChunk& rows) const {
  for (const auto& input : _inputs) {
    auto& values = rows.data[input.column];
    if (values.GetType().InternalType() == duckdb::PhysicalType::VARCHAR) {
      duckdb::StringVector::GetStringBuffer(values).BorrowTexts();
    }
  }
}

void KeyedRows::Fill(const duckdb::DataChunk& input,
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
      const auto exact = ExactColumn(column);
      if (!exact) {
        duckdb::CreateSortKeyHelpers::CreateSortKey(
          values, count, _order_modifiers[order], rows.data[column]);
      } else if (duckdb::CreateSortKeyHelpers::CreateCheckedSortKey(
                   values, count, _order_modifiers[order], rows.data[column])) {
        duckdb::ConstantVector::SetNull(rows.data[*exact],
                                        duckdb::count_t(count));
      } else {
        PutIntoLists(values, count, rows.data[*exact]);
      }
    } else {
      rows.data[column].Reference(values);
    }
  }
  rows.SetChildCardinality(count);
  if (!_can_have_null &&
      absl::c_any_of(rows.data, duckdb::VectorOperations::HasNull)) {
    ThrowWrongStatistics("a NULL that its statistics rule out");
  }
}

std::string KeyedRows::SortKeyOf(const duckdb::DataChunk& rows,
                                 size_t row) const {
  duckdb::UnifiedVectorFormat format;
  return SortKey([&](size_t column, [[maybe_unused]] size_t words,
                     duckdb::string_t&) -> duckdb::const_data_ptr_t {
    SDB_ASSERT(words == 0);
    const auto& values = rows.data[column];
    values.ToUnifiedFormat(format);
    const auto at = format.sel->get_index(row);
    if (!format.validity.RowIsValid(at)) {
      return nullptr;
    }
    return format.data +
           at * duckdb::GetTypeIdSize(values.GetType().InternalType());
  });
}

}  // namespace irs
