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

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <type_traits>
#include <utility>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"

namespace irs {
namespace {

template<size_t Part, typename T>
void FillWords(const duckdb::UnifiedVectorFormat& format, size_t count,
               uint64_t flip, uint64_t null_word, uint64_t* IRS_RESTRICT to) {
  const T* IRS_RESTRICT const data =
    duckdb::UnifiedVectorFormat::GetData<T>(format);
  const auto& sel = *format.sel;
  if (!format.validity.CannotHaveNull()) {
    for (size_t i = 0; i < count; ++i) {
      const auto at = sel.get_index(i);
      to[i] = format.validity.RowIsValid(at)
                ? OrderedWord<Part>(data[at]) ^ flip
                : null_word;
    }
  } else if (sel.IsSet()) {
    for (size_t i = 0; i < count; ++i) {
      to[i] = OrderedWord<Part>(data[sel.get_index(i)]) ^ flip;
    }
  } else {
    for (size_t i = 0; i < count; ++i) {
      to[i] = OrderedWord<Part>(data[i]) ^ flip;
    }
  }
}

}  // namespace

ordering::WordRow* SortRows(const ordering::KeyPlan<KeyArrays>& plan,
                            ordering::WordRow* items, size_t n) {
  const auto keys = plan.SortKeys();
  keys.Load(items, n, 0);
  return ordering::RadixSort(items, items + n, n, keys);
}

ordering::WordRow* SortTexts(const duckdb::string_t* texts,
                             ordering::WordRow* items, size_t n) {
  const ordering::KeyPart<KeyArrays::Source> text{
    .source = {.texts = texts},
    .is_text = true,
  };
  return SortRows({KeyArrays{}, {&text, 1}}, items, n);
}

void SortTextsInPlace(std::span<duckdb::string_t> texts) {
  const size_t n = texts.size();
  if (n < 2) {
    return;
  }
  const auto items = std::make_unique_for_overwrite<ordering::WordRow[]>(2 * n);
  for (size_t i = 0; i < n; ++i) {
    items[i].row = i;
  }
  const ordering::WordRow* const sorted =
    SortTexts(texts.data(), items.get(), n);
  const std::vector<duckdb::string_t> unsorted{texts.begin(), texts.end()};
  for (size_t i = 0; i < n; ++i) {
    texts[i] = unsorted[sorted[i].row];
  }
}

KeyColumns::Column::Column(const duckdb::LogicalType& type,
                           duckdb::OrderModifiers modifiers)
  : type{type.InternalType()},
    modifiers{modifiers},
    words_per_row{OrderedWordsOf(this->type)} {
  is_text = words_per_row == 0;
  is_encoded = IsEncodedKey(type);
}

KeyColumns::KeyColumns(std::span<const duckdb::LogicalType> types,
                       std::span<const duckdb::OrderModifiers> modifiers,
                       size_t capacity, TextOwner owner)
  : _heap{duckdb::Allocator::DefaultAllocator()}, _owner{owner} {
  SDB_ASSERT(types.size() == modifiers.size());
  _columns.reserve(types.size());
  std::vector<bool> is_encoded;
  is_encoded.reserve(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    _columns.emplace_back(types[i], modifiers[i]);
    _has_text |= _columns.back().is_text;
    is_encoded.push_back(_columns.back().is_encoded);
  }
  if (_has_text) {
    const std::vector<duckdb::LogicalType> blobs(types.size(),
                                                 duckdb::LogicalType::BLOB);
    _encoded.Initialize(duckdb::Allocator::DefaultAllocator(), blobs,
                        is_encoded);
  }
  MakeRoom(capacity);
}

uint64_t KeyColumns::ColumnBytes(const duckdb::LogicalType& type) {
  const size_t words = OrderedWordsOf(type.InternalType());
  return words == 0 ? sizeof(duckdb::string_t) + sizeof(uint8_t)
                    : (words + 1) * sizeof(uint64_t);
}

void KeyColumns::MakeRoom(size_t rows) {
  if (rows <= _capacity) {
    return;
  }
  _capacity = std::max(rows, 2 * _capacity);
  for (Column& column : _columns) {
    if (column.is_text) {
      column.texts.resize(_capacity);
    }
    for (size_t part = 0; part < column.words_per_row; ++part) {
      column.words[part].resize(_capacity);
    }
    if (column.has_null) {
      if (column.is_text) {
        column.nulls.resize(_capacity);
      } else {
        column.null_ranks.resize(_capacity);
      }
    }
  }
}

void KeyColumns::Append(const duckdb::DataChunk& keys) {
  const size_t count = keys.size();
  SDB_ASSERT(keys.ColumnCount() == _columns.size());
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (count == 0) {
    return;
  }
  MakeRoom(_rows + count);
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
    uint64_t* const ranks = column.null_ranks.data();
    if (!std::exchange(column.has_null, true)) {
      std::fill_n(ranks, _rows, uint64_t{column.NullsFirst()});
    }
    for (size_t i = 0; i < count; ++i) {
      ranks[_rows + i] = is_valid(i) == column.NullsFirst();
    }
  } else if (column.has_null) {
    std::fill_n(column.null_ranks.data() + _rows, count,
                uint64_t{column.NullsFirst()});
  }
  const bool starts = valid != 0 && !std::exchange(column.has_value, true);
  duckdb::VisitPhysicalType(column.type, [&]<typename T>() {
    const auto add = [&]<size_t Part>() {
      uint64_t* const words = column.words[Part].data();
      ordering::WordRange& range = column.ranges[Part];
      if (starts) {
        const T* const data = duckdb::UnifiedVectorFormat::GetData<T>(format);
        const uint64_t word =
          OrderedWord<Part>(data[sel.get_index(first)]) ^ column.Flip();
        range = {word, word, 0};
        column.null_words[Part] = word;
        std::fill_n(words, _rows, word);
      }
      FillWords<Part, T>(format, count, column.Flip(), column.null_words[Part],
                         words + _rows);
      if (column.has_value) {
        range.Add(ordering::WordRange::Of(words + _rows, count));
      }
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
    if (!std::exchange(column.has_null, true)) {
      std::fill_n(nulls, _rows, uint8_t{0});
    }
    for (size_t i = 0; i < count; ++i) {
      nulls[_rows + i] = !format.validity.RowIsValid(sel.get_index(i));
    }
  } else if (column.has_null) {
    std::fill_n(column.nulls.data() + _rows, count, uint8_t{0});
  }
}

const SharedText& KeyColumns::Share(Column& column) const {
  const duckdb::string_t* const texts = column.texts.data();
  const uint8_t* const nulls = column.has_null ? column.nulls.data() : nullptr;
  size_t row = column.shared_rows;
  for (; row < _rows && !column.shared.Differs(); ++row) {
    if (!nulls || nulls[row] == 0) {
      column.shared.Add(texts[row].AsView());
    }
  }
  column.shared_rows = row;
  return column.shared;
}

void KeyColumns::Column::ForgetShared() {
  shared.Clear();
  shared_rows = 0;
}

void KeyColumns::Column::Clear() {
  const bool keeps_ranks = !is_text && expected.has_null;
  has_value = keeps_ranks;
  has_null = keeps_ranks;
  ForgetShared();
  ranges = expected.words;
  for (size_t part = 0; part < ranges.size(); ++part) {
    null_words[part] =
      keeps_ranks && !ranges[part].Empty() ? ranges[part].least : 0;
  }
}

void KeyColumns::KeepLast() {
  SDB_ASSERT(_rows != 0);
  const size_t last = _rows - 1;
  for (Column& column : _columns) {
    if (column.is_text) {
      column.kept_text = column.texts[last].AsView();
      column.texts[0] = duckdb::string_t{column.kept_text};
      if (column.has_null) {
        column.nulls[0] = column.nulls[last];
      }
      column.ForgetShared();
      continue;
    }
    for (size_t part = 0; part < column.words_per_row; ++part) {
      column.words[part][0] = column.words[part][last];
    }
    if (column.has_null) {
      column.null_ranks[0] = column.null_ranks[last];
    }
  }
  _heap.Reset();
  _rows = 1;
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
  if (column.has_null) {
    column.null_ranks.resize(_capacity);
  }
}

KeyRange KeyRange::Of(const duckdb::LogicalType& type,
                      const duckdb::OrderModifiers& modifiers,
                      const duckdb::BaseStatistics* statistics) {
  const auto between = [flip = FlipOf(modifiers)](uint64_t one,
                                                  uint64_t other) {
    const auto [least, most] = std::minmax({one ^ flip, other ^ flip});
    return ordering::WordRange{least, most, least == most ? 0 : ~uint64_t{0}};
  };
  const auto whole = between(0, ~uint64_t{0});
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
  Parts parts;
  parts.reserve(3 * _columns.size());
  VisitParts([&](auto part, size_t column) {
    if (part.is_text) {
      part.shared = Share(_columns[column]).bytes.size();
    }
    parts.push_back(part);
  });
  return parts;
}

std::vector<KeyRange> KeyColumns::Ranges() {
  std::vector<KeyRange> ranges;
  ranges.reserve(_columns.size());
  for (Column& column : _columns) {
    ranges.push_back({
      .words = column.ranges,
      .shared = column.is_text ? Share(column) : SharedText{},
      .has_null = column.has_null,
    });
  }
  return ranges;
}

std::vector<SortedKey> KeyColumns::SortedKeys(const uint32_t* order) {
  const auto sorted = [&](const uint64_t* words) {
    auto to = std::make_unique_for_overwrite<uint64_t[]>(_rows);
    for (size_t i = 0; i < _rows; ++i) {
      to[i] = words[order[i]];
    }
    return to;
  };
  std::vector<SortedKey> keys(_columns.size());
  for (size_t i = 0; i < _columns.size(); ++i) {
    const Column& column = _columns[i];
    if (column.is_text) {
      if (i == 0) {
        keys[i].words[0] = sorted(FirstTextWords());
      }
      continue;
    }
    if (column.has_null) {
      keys[i].null_ranks = sorted(column.null_ranks.data());
    }
    for (size_t part = 0; part < column.words_per_row; ++part) {
      keys[i].words[part] = sorted(column.words[part].data());
    }
  }
  return keys;
}

const uint64_t* KeyColumns::FirstTextWords() {
  ordering::WordRow* const items = RoomFor(_items, _rows);
  for (size_t row = 0; row < _rows; ++row) {
    items[row].row = row;
  }
  const auto parts = KeyParts();
  const ordering::KeyPlan<KeyArrays> plan{KeyArrays{}, {parts.data(), 1}};
  plan.SortKeys().Load(items, _rows, 0);
  uint64_t* const words = RoomFor(_scratch, _rows);
  for (size_t row = 0; row < _rows; ++row) {
    words[row] = items[row].word;
  }
  return words;
}

KeyColumns::Sorter::Sorter(KeyColumns& keys) : _keys{keys} {
  const auto parts = keys.KeyParts();
  if (keys._has_text) {
    _plan.emplace(KeyArrays{}, parts);
    return;
  }
  std::vector<const uint64_t*> words;
  std::vector<ordering::WordRange> ranges;
  words.reserve(parts.size());
  ranges.reserve(parts.size());
  for (const auto& part : parts) {
    words.push_back(part.source.words);
    ranges.push_back(part.range);
  }
  _words.emplace(words, ranges);
}

void OrderedWords(const duckdb::Vector& values, size_t count, uint64_t* to) {
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  duckdb::VisitPhysicalType(values.GetType().InternalType(), [&]<typename T>() {
    FillWords<0, T>(format, count, 0, 0, to);
  });
}

}  // namespace irs
