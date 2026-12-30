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

#include "server/execution/sort/key_vectors.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <vector>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

std::vector<KeyVectors::Column> ColumnsOf(
  std::span<const duckdb::LogicalType> types,
  std::span<const duckdb::OrderModifiers> modifiers,
  std::span<const KeyRange> ranges) {
  std::vector<KeyVectors::Column> columns(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    SDB_ASSERT(!IsEncodedKey(types[i]));
    auto& column = columns[i];
    column.type = types[i].InternalType();
    column.flip = FlipOf(modifiers[i], column.type);
    column.null_words = {ranges[i].words[0].least, ranges[i].words[1].least};
    column.nulls_first = NullsFirst(modifiers[i]);
  }
  return columns;
}

template<size_t Part, typename T>
ordering::WordRange WordsOf(const KeyVectors::Column& column, size_t begin,
                            size_t end) {
  const auto& format = column.format;
  const bool can_have_null = !format.validity.CannotHaveNull();
  ordering::WordRange range;
  WithOrderedWords<Part, T>(format, column.flip, 0, [&](const auto& word_at) {
    for (size_t row = begin; row < end; ++row) {
      if (can_have_null &&
          !format.validity.RowIsValidUnsafe(format.sel->get_index(row))) {
        continue;
      }
      const uint64_t word = word_at(row);
      range.varying |= range.Empty() ? 0 : word ^ range.least;
      range.least = std::min(range.least, word);
      range.most = std::max(range.most, word);
    }
  });
  return range;
}

SharedText SharedTextOf(const KeyVectors::Column& column, size_t begin,
                        size_t end) {
  const auto& format = column.format;
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  SharedText shared;
  for (size_t row = begin; row < end && !shared.Differs(); ++row) {
    const auto at = format.sel->get_index(row);
    if (format.validity.RowIsValid(at)) {
      shared.Add(texts[at].AsView());
    }
  }
  return shared;
}

bool HasNull(const KeyVectors::Column& column, size_t begin, size_t end) {
  const auto& format = column.format;
  if (format.validity.CannotHaveNull()) {
    return false;
  }
  for (size_t row = begin; row < end; ++row) {
    if (!format.validity.RowIsValidUnsafe(format.sel->get_index(row))) {
      return true;
    }
  }
  return false;
}

KeyRange RangeOf(const KeyVectors::Column& column, size_t begin, size_t end) {
  KeyRange range{.has_null = HasNull(column, begin, end)};
  if (OrderedWordsOf(column.type) == 0) {
    range.shared = SharedTextOf(column, begin, end);
    return range;
  }
  irs::Resolve<duckdb::FixedWidthTypes>(
    column.type, [&]<typename T> IRS_FORCE_INLINE {
      range.words[0] = WordsOf<0, T>(column, begin, end);
      if constexpr (kOrderedWords<T> == 2) {
        range.words[1] = WordsOf<1, T>(column, begin, end);
      }
    });
  return range;
}

bool Includes(const KeyRange& range, const KeyRange& other) {
  for (size_t part = 0; part < range.words.size(); ++part) {
    const auto& words = range.words[part];
    const auto& others = other.words[part];
    if (!others.Empty() &&
        (others.least < words.least || words.most < others.most)) {
      return false;
    }
  }
  const auto& shared = other.shared;
  const bool shares_text =
    !shared.has_text ||
    (range.shared.has_text && shared.bytes.starts_with(range.shared.bytes));
  return shares_text && (range.has_null || !other.has_null);
}

void Widen(KeyRange& range) {
  for (auto& words : range.words) {
    if (words.Empty() || words.least == words.most) {
      continue;
    }
    const uint64_t width = words.most - words.least;
    words.least -= std::min(width, words.least);
    words.most += std::min(width, ~words.most);
    words.varying = ~uint64_t{0};
  }
}

KeyVectors::Plan PlanOf(std::span<const KeyVectors::Column> columns,
                        std::span<const duckdb::OrderModifiers> modifiers,
                        std::span<const KeyRange> ranges) {
  using Values = KeyVectors::Values;
  std::vector<ordering::KeyPart<Values::Source>> parts;
  for (uint32_t i = 0; i < columns.size(); ++i) {
    VisitKeyParts(
      columns[i].type, modifiers[i], ranges[i],
      [&](uint32_t part) { return Values::Source{.column = i, .part = part}; },
      [&](const auto& part) { parts.push_back(part); });
  }
  return KeyVectors::Plan{Values{columns.data()}, parts};
}

}  // namespace

KeyVectors::KeyVectors(std::span<const duckdb::LogicalType> types,
                       std::span<const duckdb::OrderModifiers> modifiers,
                       std::span<const KeyRange> ranges)
  : _columns{ColumnsOf(types, modifiers, ranges)},
    _modifiers{modifiers.begin(), modifiers.end()},
    _ranges{ranges.begin(), ranges.end()},
    _plan{PlanOf(_columns, modifiers, ranges)},
    _fits_one_word{KeyRows().LastForAll(0)} {}

std::vector<KeyRange> KeyVectors::MeasureRanges(size_t begin,
                                                size_t end) const {
  std::vector<KeyRange> ranges;
  ranges.reserve(_columns.size());
  for (const auto& column : _columns) {
    ranges.push_back(RangeOf(column, begin, end));
  }
  return ranges;
}

void KeyVectors::SetRanges(std::vector<KeyRange> ranges) {
  _ranges = std::move(ranges);
  for (size_t i = 0; i < _columns.size(); ++i) {
    const auto& words = _ranges[i].words;
    _columns[i].null_words = {words[0].least, words[1].least};
  }
  _plan = PlanOf(_columns, _modifiers, _ranges);
}

void KeyVectors::ClearRanges() {
  if (!_fits_one_word) {
    SetRanges(std::vector<KeyRange>(_columns.size()));
  }
}

void KeyVectors::FitRanges(size_t begin, size_t end) {
  if (!_fits_one_word) {
    SetRanges(MeasureRanges(begin, end));
  }
}

bool KeyVectors::WidenRanges(size_t begin, size_t end) {
  if (_fits_one_word) {
    return false;
  }
  auto ranges = MeasureRanges(begin, end);
  if (absl::c_equal(_ranges, ranges, Includes)) {
    return false;
  }
  for (size_t i = 0; i < ranges.size(); ++i) {
    ranges[i].Add(_ranges[i]);
    Widen(ranges[i]);
  }
  SetRanges(std::move(ranges));
  return true;
}

bool KeyVectors::ShareRanges(KeyVectors& other) {
  if (_ranges == other._ranges) {
    return false;
  }
  auto ranges = _ranges;
  for (size_t i = 0; i < ranges.size(); ++i) {
    ranges[i].Add(other._ranges[i]);
  }
  other.SetRanges(ranges);
  SetRanges(std::move(ranges));
  return true;
}

}  // namespace irs
