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

#include "iresearch/common/sorting/key_columns.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/stream_copy.hpp"

namespace irs {
namespace {

template<size_t Part, typename T, typename Word>
void FillWords(const duckdb::UnifiedVectorFormat& format, size_t count,
               uint64_t flip, uint64_t null_word, Word* IRS_RESTRICT to) {
  WithOrderedWords<Part, T>(format, flip, null_word, [&](auto word_of) {
    for (size_t i = 0; i < count; ++i) {
      to[i] = static_cast<Word>(word_of(i));
    }
  });
}

template<typename T>
ordering::WordRange RangeOf(const duckdb::UnifiedVectorFormat& format,
                            size_t count, uint64_t flip) {
  const T* const data = duckdb::UnifiedVectorFormat::GetData<T>(format);
  const auto& sel = *format.sel;
  const T first = data[sel.get_index(0)];
  T least = first;
  T most = first;
  T varying = 0;
  const auto add = [&](auto value_at) {
    for (size_t i = 0; i < count; ++i) {
      const T value = value_at(i);
      least = std::min(least, value);
      most = std::max(most, value);
      varying |= value ^ first;
    }
  };
  if (sel.IsSet()) {
    add([&](size_t i) { return data[sel.get_index(i)]; });
  } else {
    add([&](size_t i) { return data[i]; });
  }
  const auto [one, other] =
    std::minmax({OrderedWord<0>(least) ^ flip, OrderedWord<0>(most) ^ flip});
  return {one, other, OrderedWord<0>(varying) ^ OrderedWord<0>(T{0})};
}

class TextSorter {
 public:
  void Sort(std::span<duckdb::string_t> texts) {
    constexpr size_t kMostAtOnce = size_t{1} << 20;
    const size_t n = texts.size();
    if (n > kMostAtOnce) {
      ordering::Select(texts.data(), n, n / 2, std::less<>{});
      Sort(texts.first(n / 2));
      Sort(texts.subspan(n / 2));
      return;
    }
    ordering::WordRow* const items = _rows.Start(n);
    for (size_t i = 0; i < n; ++i) {
      items[i].row = i;
    }
    const auto sorted = SortTexts(texts.data(), _rows, n);
    static_assert(kMostAtOnce <= ordering::kMostSpareItems);
    static_assert(sizeof(duckdb::string_t) == sizeof(ordering::WordRow));
    ordering::WordRow* const unsorted =
      sorted.data() == items ? items + n : items;
    std::memcpy(unsorted, texts.data(), n * sizeof(duckdb::string_t));
    for (size_t i = 0; i < n; ++i) {
      std::memcpy(&texts[i], &unsorted[sorted[i].row],
                  sizeof(duckdb::string_t));
    }
  }

 private:
  ordering::SortBuffer<ordering::WordRow> _rows;
};

}  // namespace

template class ordering::KeySorter<KeyArrays>;

std::span<const ordering::WordRow> SortTexts(
  const duckdb::string_t* texts, ordering::SortBuffer<ordering::WordRow>& rows,
  size_t n) {
  const ordering::KeyPart<KeyArrays::Source> text{
    .source = {.texts = texts},
    .is_text = true,
  };
  return ordering::KeyPlan<KeyArrays>{KeyArrays{}, {&text, 1}}.Sort(rows, n);
}

void SortTextsInPlace(std::span<duckdb::string_t> texts) {
  if (!absl::c_is_sorted(texts)) {
    TextSorter{}.Sort(texts);
  }
}

KeyColumns::Column::Column(const duckdb::LogicalType& type,
                           duckdb::OrderModifiers modifiers,
                           const duckdb::Allocator& allocator)
  : type{type.InternalType()},
    modifiers{modifiers},
    key_modifiers{IsEncodedKey(type) ? duckdb::OrderModifiers{} : modifiers},
    is_text{OrderedWordsOf(this->type) == 0},
    is_encoded{IsEncodedKey(type)},
    words_per_row{OrderedWordsOf(this->type)},
    word_bytes{OrderedWordBytes(this->type)},
    words{ScratchVector<uint8_t>(allocator), ScratchVector<uint8_t>(allocator)},
    null_ranks(allocator),
    texts(allocator),
    nulls(allocator) {}

KeyArrays::Source KeyColumns::Column::SourceOf(uint32_t part) const {
  if (is_text) {
    return {.texts = texts.data(),
            .nulls = range.has_null ? nulls.data() : nullptr};
  }
  if (part == kNullRank) {
    return {.words = null_ranks.data(), .word_bytes = sizeof(uint8_t)};
  }
  return {.words = words[part].data(), .word_bytes = word_bytes};
}

KeyColumns::KeyColumns(std::span<const duckdb::LogicalType> types,
                       std::span<const duckdb::OrderModifiers> modifiers,
                       size_t capacity, TextOwner owner,
                       duckdb::Allocator& allocator)
  : _buffers{.entries = ordering::SortBuffer<uint64_t>{allocator},
             .items = ordering::SortBuffer<ordering::WordRow>{allocator}},
    _heap{allocator},
    _owner{owner} {
  SDB_ASSERT(types.size() == modifiers.size());
  _columns.reserve(types.size());
  std::vector<bool> is_encoded;
  is_encoded.reserve(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    _columns.emplace_back(types[i], modifiers[i], allocator);
    is_encoded.push_back(_columns.back().is_encoded);
  }
  if (absl::c_linear_search(is_encoded, true)) {
    const std::vector<duckdb::LogicalType> blobs(types.size(),
                                                 duckdb::LogicalType::BLOB);
    _encoded.Initialize(allocator, blobs, is_encoded);
  }
  Reserve(capacity);
}

uint64_t KeyColumns::ColumnBytes(const duckdb::LogicalType& type) {
  const auto physical = type.InternalType();
  const size_t words = OrderedWordsOf(physical);
  return sizeof(uint8_t) + (words == 0 ? sizeof(duckdb::string_t)
                                       : words * OrderedWordBytes(physical));
}

void KeyFootprint::AddColumn(const duckdb::LogicalType& type, uint64_t bytes) {
  row_bytes += KeyColumns::ColumnBytes(type);
  if (OrderedWordsOf(type.InternalType()) == 0) {
    has_text = true;
    text_bytes += bytes;
  }
}

void KeyFootprint::AddRows(const KeyFootprint& other) {
  row_bytes = std::max(row_bytes, other.row_bytes);
  text_bytes += other.text_bytes;
  has_text |= other.has_text;
}

uint64_t KeyFootprint::ArrayBytes(uint64_t rows) const {
  return rows * row_bytes + text_bytes;
}

uint64_t KeyFootprint::SortBytes(uint64_t rows) const {
  return has_text ? ordering::SortBuffer<ordering::WordRow>::BytesFor(rows)
                  : ordering::SortBuffer<uint64_t>::BytesFor(rows);
}

void KeyColumns::Reserve(size_t rows) {
  if (rows <= _capacity) {
    return;
  }
  _capacity = rows;
  const auto grow = [&](auto& values, size_t per_row = 1) {
    values.reserve(rows * per_row);
    values.resize(rows * per_row);
  };
  for (Column& column : _columns) {
    if (column.is_text) {
      grow(column.texts);
    }
    for (size_t part = 0; part < column.words_per_row; ++part) {
      grow(column.words[part], column.word_bytes);
    }
    if (column.range.has_null) {
      if (column.is_text) {
        grow(column.nulls);
      } else {
        grow(column.null_ranks);
      }
    }
  }
}

void KeyColumns::MakeRoom(size_t rows) {
  if (rows > _capacity) {
    Reserve(std::max(rows, _capacity + _capacity / 2));
  }
}

void KeyColumns::Reorder(size_t begin, std::span<const uint32_t> order) {
  ScratchVector<uint8_t> room;
  const auto reorder = [&]<typename T>(T* values) {
    T* const from = values + begin;
    T* const to = reinterpret_cast<T*>(RoomFor(room, order.size() * sizeof(T)));
    for (size_t i = 0; i < order.size(); ++i) {
      to[i] = from[order[i]];
    }
    std::copy_n(to, order.size(), from);
  };
  for (Column& column : _columns) {
    for (size_t part = 0; part < column.words_per_row; ++part) {
      VisitOrderedWord(column.word_bytes, [&]<typename Word>() {
        reorder(column.Words<Word>(part));
      });
    }
    for (auto* const nulls : {&column.null_ranks, &column.nulls}) {
      if (!nulls->empty()) {
        reorder(nulls->data());
      }
    }
    if (column.is_text) {
      reorder(column.texts.data());
    }
  }
}

void KeyColumns::Append(const duckdb::DataChunk& keys) {
  const size_t count = keys.size();
  SDB_ASSERT(keys.ColumnCount() == _columns.size());
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (_rows + count > _capacity) {
    Reserve(std::max(_rows + count, 4 * _capacity));
  }
  _encoded.Reset();
  for (size_t i = 0; i < _columns.size(); ++i) {
    Column& column = _columns[i];
    const duckdb::Vector& values = keys.data[i];
    if (column.is_encoded) {
      duckdb::CreateSortKeyHelpers::CreateSortKey(
        values, count, column.modifiers, _encoded.data[i]);
      AppendText(column, _encoded.data[i], count);
    } else if (column.is_text) {
      AppendText(column, values, count);
    } else {
      AppendFixed(column, values, count);
    }
  }
  _rows += count;
}

void KeyColumns::AppendFixed(Column& column, const duckdb::Vector& values,
                             size_t count) {
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  const auto& sel = *format.sel;
  const uint64_t flip = FlipOf(column.modifiers, column.type);
  const bool nulls_first = NullsFirst(column.modifiers);
  const auto is_valid = [&](size_t i) {
    return format.validity.RowIsValid(sel.get_index(i));
  };
  size_t valid = 0;
  size_t first = 0;
  if (format.validity.CannotHaveNull()) {
    valid = count;
  } else {
    for (size_t i = count; i-- > 0;) {
      valid += is_valid(i);
      first = is_valid(i) ? i : first;
    }
  }
  if (valid != count) {
    column.null_ranks.resize(_capacity);
    uint8_t* const ranks = column.null_ranks.data();
    if (!std::exchange(column.range.has_null, true)) {
      std::fill_n(ranks, _rows, uint8_t{nulls_first});
    }
    for (size_t i = 0; i < count; ++i) {
      ranks[_rows + i] = is_valid(i) == nulls_first;
    }
  } else if (column.range.has_null) {
    std::fill_n(column.null_ranks.data() + _rows, count, uint8_t{nulls_first});
  }
  const bool starts = valid != 0 && column.range.words[0].Empty();
  duckdb::VisitPhysicalType(column.type, [&]<typename T>() {
    using Word = OrderedWordOf<T>;
    const auto add = [&]<size_t Part>() {
      Word* const words = column.Words<Word>(Part);
      ordering::WordRange& range = column.range.words[Part];
      if (starts) {
        const T* const data = duckdb::UnifiedVectorFormat::GetData<T>(format);
        const uint64_t word =
          OrderedWord<Part>(data[sel.get_index(first)]) ^ flip;
        range = {word, word, 0};
        column.null_words[Part] = word;
        std::fill_n(words, _rows, static_cast<Word>(word));
      }
      FillWords<Part, T>(format, count, flip, column.null_words[Part],
                         words + _rows);
      if (valid == 0) {
        return;
      }
      if constexpr (std::is_integral_v<T>) {
        if (valid == count) {
          range.Add(RangeOf<T>(format, count, flip));
          return;
        }
      }
      range.Add(ordering::WordRange::Of(words + _rows, count));
    };
    add.template operator()<0>();
    if constexpr (kOrderedWords<T> == 2) {
      add.template operator()<1>();
    }
  });
}

void KeyColumns::AppendText(Column& column, const duckdb::Vector& values,
                            size_t count) {
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  const auto& sel = *format.sel;
  const auto* const data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  const bool copies = _owner == TextOwner::Columns || column.is_encoded;
  duckdb::string_t* const texts = column.texts.data() + _rows;
  bool has_null = false;
  for (size_t i = 0; i < count; ++i) {
    const auto at = sel.get_index(i);
    if (!format.validity.RowIsValid(at)) {
      has_null = true;
      texts[i] = duckdb::string_t{uint32_t{0}};
      continue;
    }
    texts[i] = data[at];
    if (copies && !texts[i].IsInlined()) {
      const auto size = static_cast<uint32_t>(texts[i].GetSize());
      auto* const bytes = reinterpret_cast<char*>(_heap.Allocate(size));
      std::memcpy(bytes, texts[i].GetData(), size);
      texts[i] = duckdb::string_t{bytes, size};
    }
  }
  if (has_null) {
    column.nulls.resize(_capacity);
    uint8_t* const nulls = column.nulls.data();
    if (!std::exchange(column.range.has_null, true)) {
      std::fill_n(nulls, _rows, uint8_t{0});
    }
    for (size_t i = 0; i < count; ++i) {
      nulls[_rows + i] = !format.validity.RowIsValid(sel.get_index(i));
    }
  } else if (column.range.has_null) {
    std::fill_n(column.nulls.data() + _rows, count, uint8_t{0});
  }
}

void KeyColumns::ShareTexts() {
  for (Column& column : _columns) {
    if (!column.is_text) {
      continue;
    }
    const duckdb::string_t* const texts = column.texts.data();
    const uint8_t* const nulls =
      column.range.has_null ? column.nulls.data() : nullptr;
    SharedText& shared = column.range.shared;
    size_t& row = column.shared_rows;
    for (; row < _rows && !shared.Differs(); ++row) {
      if (!nulls || nulls[row] == 0) {
        shared.Add(texts[row].AsView());
      }
    }
  }
}

void KeyColumns::Column::Clear() {
  range = expected;
  range.shared.Clear();
  range.has_null = !is_text && expected.has_null;
  shared_rows = 0;
  for (size_t part = 0; part < null_words.size(); ++part) {
    null_words[part] = range.has_null ? range.words[part].least : 0;
  }
}

void KeyColumns::DropRows() {
  ShareTexts();
  for (Column& column : _columns) {
    column.shared_rows = 0;
  }
  _rows = 0;
  _heap.Reset();
}

void KeyColumns::Clear() {
  _rows = 0;
  _heap.Reset();
  for (Column& column : _columns) {
    column.Clear();
  }
}

void KeyColumns::Expect(size_t i, const KeyRange& range) {
  SDB_ASSERT(_rows == 0);
  Column& column = _columns[i];
  column.expected = range;
  column.Clear();
  if (column.range.has_null) {
    column.null_ranks.resize(_capacity);
  }
}

KeyRange KeyRange::Of(const duckdb::LogicalType& type,
                      const duckdb::OrderModifiers& modifiers,
                      const duckdb::BaseStatistics* statistics) {
  const auto between = [flip = FlipOf(modifiers, type.InternalType())](
                         uint64_t one, uint64_t other) {
    const auto [least, most] = std::minmax({one ^ flip, other ^ flip});
    return ordering::WordRange{least, most, least == most ? 0 : ~uint64_t{0}};
  };
  constexpr ordering::WordRange whole{0, ~uint64_t{0}, ~uint64_t{0}};
  KeyRange range{
    .words = {whole, whole},
    .has_null = !statistics || statistics->CanHaveNull(),
  };
  if (!duckdb::TypeIsConstantSize(type.InternalType())) {
    range.shared.has_text = true;
    return range;
  }
  duckdb::VisitPhysicalType(type.InternalType(), [&]<typename T>() {
    if constexpr (std::is_integral_v<T>) {
      auto least = std::numeric_limits<T>::min();
      auto most = std::numeric_limits<T>::max();
      if (statistics && duckdb::NumericStats::HasMinMax(*statistics)) {
        least = duckdb::NumericStats::GetMin<T>(*statistics);
        most = duckdb::NumericStats::GetMax<T>(*statistics);
      }
      range.words[0] = between(OrderedWord<0>(least), OrderedWord<0>(most));
    } else if constexpr (std::is_same_v<T, float>) {
      range.words[0] = between(0, std::numeric_limits<uint32_t>::max());
    }
  });
  return range;
}

void KeyRange::Add(const KeyRange& other) {
  for (size_t part = 0; part < words.size(); ++part) {
    words[part].Add(other.words[part]);
  }
  if (other.shared.has_text) {
    shared.Add(other.shared.bytes);
  }
  has_null |= other.has_null;
}

KeyColumns::Parts KeyColumns::KeyParts() {
  ShareTexts();
  Parts parts;
  parts.reserve(3 * _columns.size());
  VisitParts([&](const auto& part, size_t) { parts.push_back(part); });
  return parts;
}

std::vector<KeyRange> KeyColumns::Ranges() {
  ShareTexts();
  std::vector<KeyRange> ranges;
  ranges.reserve(_columns.size());
  for (const Column& column : _columns) {
    ranges.push_back(column.range);
  }
  return ranges;
}

void KeyColumns::StartWords(std::span<const uint32_t> order, bool streams,
                            uint64_t* to) {
  const auto parts = KeyParts();
  const ordering::KeyPlan<KeyArrays> plan{KeyArrays{}, parts};
  const auto keys = plan.SortKeys();
  uint64_t* const words = _buffers.entries.Start(_rows);
  constexpr size_t kAtOnce = 512;
  std::array<ordering::WordRow, kAtOnce> items;
  for (size_t begin = 0; begin < _rows; begin += kAtOnce) {
    const size_t count = std::min(_rows - begin, kAtOnce);
    for (size_t i = 0; i < count; ++i) {
      items[i].row = begin + i;
    }
    keys.Load(items.data(), count, 0);
    for (size_t i = 0; i < count; ++i) {
      words[begin + i] = items[i].word;
    }
  }
  std::array<uint64_t, kAtOnce> chunk;
  for (size_t begin = 0; begin < order.size(); begin += kAtOnce) {
    const size_t count = std::min(order.size() - begin, kAtOnce);
    for (size_t i = 0; i < count; ++i) {
      chunk[i] = words[order[begin + i]];
    }
    const size_t bytes = count * sizeof(uint64_t);
    if (streams) {
      StreamCopy(to + begin, chunk.data(), bytes);
    } else {
      std::memcpy(to + begin, chunk.data(), bytes);
    }
  }
}

void OrderedWords(const duckdb::Vector& values, size_t count, uint64_t* to) {
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  duckdb::VisitPhysicalType(values.GetType().InternalType(), [&]<typename T>() {
    FillWords<0, T>(format, count, 0, 0, to);
  });
}

}  // namespace irs
