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

#include "server/execution/sort/row_order_check.hpp"

#include <algorithm>

#include "iresearch/utils/compiler.hpp"

namespace duckdb {

RowOrderCheck::Key::Key(std::span<const LogicalType> type,
                        std::span<const OrderModifiers> modifiers)
  : words(type, modifiers, 0, irs::KeyColumns::TextOwner::Caller) {
  values.InitializeEmpty(type);
}

RowOrderCheck::RowOrderCheck(std::span<const LogicalType> types,
                             std::span<const OrderModifiers> modifiers,
                             std::span<const column_t> columns_p,
                             const idx_t partition_keys_p)
  : columns(columns_p.begin(), columns_p.end()),
    partition_keys(partition_keys_p) {
  keys.reserve(columns.size());
  for (idx_t i = 0; i < columns.size(); ++i) {
    keys.push_back(
      std::make_unique<Key>(types.subspan(i, 1), modifiers.subspan(i, 1)));
  }
}

template<typename WordOf>
void RowOrderCheck::AddSteps(WordOf word_of, const int8_t step) {
  const auto count = pairs;
  auto* IRS_RESTRICT const known = steps.data();
  for (idx_t i = 0; i < count; ++i) {
    const auto found = static_cast<int8_t>(
      ((word_of(i) > word_of(i + 1)) - (word_of(i) < word_of(i + 1))) * step);
    known[i] = known[i] ? known[i] : found;
  }
}

void RowOrderCheck::CompareKey(Key& key, const Vector& values,
                               const idx_t count, const int8_t step) {
  key.values.data[0].Reference(values);
  key.values.SetChildCardinality(count);
  key.words.Clear();
  key.words.Append(key.values);
  key.words.VisitParts([&](const auto& part, idx_t) {
    if (part.is_text) {
      AddTextSteps(part, step);
    } else {
      irs::KeyArrays{}.With(part.source,
                            [&](auto word_of) { AddSteps(word_of, step); });
    }
  });
}

void RowOrderCheck::Compare(const DataChunk& rows) {
  pairs = rows.size() ? rows.size() - 1 : 0;
  std::fill_n(steps.begin(), pairs, int8_t(0));
  for (idx_t i = 0; i < keys.size() && HasPeers(); ++i) {
    CompareKey(*keys[i], rows.data[columns[i]], rows.size(),
               i < partition_keys ? PARTITION_STEP : ORDER_STEP);
  }

  uint32_t counts[4]{};
  for (idx_t i = 0; i < pairs; ++i) {
    counts[0] += steps[i] == -PARTITION_STEP;
    counts[1] += steps[i] == PARTITION_STEP;
    counts[2] += steps[i] == -ORDER_STEP;
    counts[3] += steps[i] == ORDER_STEP;
  }
  partitions = {counts[0], counts[1]};
  orders = {counts[2], counts[3]};
}

bool RowOrderCheck::HasPeers() const {
  uint8_t has_peers = 0;
  for (idx_t i = 0; i < pairs; ++i) {
    has_peers |= steps[i] == 0;
  }
  return has_peers != 0;
}

void RowOrderCheck::AddTextSteps(
  const irs::ordering::KeyPart<irs::KeyArrays::Source>& text,
  const int8_t step) {
  const auto back = static_cast<int8_t>(-step);
  const auto texts = text.source.texts;
  const auto nulls = text.source.nulls;
  for (idx_t i = 0; i < pairs; ++i) {
    if (steps[i]) {
      continue;
    }
    const bool before_is_null = nulls && nulls[i];
    const bool after_is_null = nulls && nulls[i + 1];
    if (before_is_null || after_is_null) {
      if (before_is_null != after_is_null) {
        steps[i] = before_is_null == text.nulls_first ? back : step;
      }
      continue;
    }
    const auto order =
      string_t::StringComparisonOperators::Compare(texts[i], texts[i + 1]);
    if (order) {
      steps[i] = (order > 0) == (text.flip == 0) ? step : back;
    }
  }
}

idx_t RowOrderCheck::BreakBegin(const bool flips_partitions) const {
  const int8_t partition_down =
    flips_partitions ? -PARTITION_STEP : PARTITION_STEP;
  idx_t begin = 1;
  while (steps[begin - 1] != partition_down && steps[begin - 1] != ORDER_STEP) {
    ++begin;
    D_ASSERT(begin <= pairs);
  }
  return begin;
}

}  // namespace duckdb
