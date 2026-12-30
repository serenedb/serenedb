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

#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::ordering {

template<typename Item>
struct Border {
  Item item;
  size_t input;
  size_t row;
};

constexpr size_t ScatteredRow(size_t input, size_t rows) {
  return (input * uint64_t{0x9E3779B97F4A7C15} >> 32) * rows >> 32;
}

template<typename Less>
auto BorderOrder(Less less) {
  return
    [less]<typename Item>(const Border<Item>& lhs, const Border<Item>& rhs) {
      if (less(lhs.item, rhs.item)) {
        return true;
      }
      if (less(rhs.item, lhs.item)) {
        return false;
      }
      return lhs.input != rhs.input ? lhs.input < rhs.input : lhs.row < rhs.row;
    };
}

template<typename Item>
struct Sample {
  Border<Item> border;
  size_t rows;
  size_t before = 0;
};

template<typename Item, typename Less>
size_t RankSamples(std::span<Sample<Item>> samples, Less less) {
  UnstableSort(samples, [before = BorderOrder(less)](const Sample<Item>& lhs,
                                                     const Sample<Item>& rhs) {
    return before(lhs.border, rhs.border);
  });
  size_t rows = 0;
  for (Sample<Item>& sample : samples) {
    sample.before = rows;
    rows += sample.rows;
  }
  return rows;
}

template<typename Item, typename Less>
TrackedVector<Border<Item>> ChooseBorders(std::span<Sample<Item>> samples,
                                          size_t parts, Less less) {
  const size_t total = RankSamples(samples, less);
  TrackedVector<Border<Item>> borders;
  borders.reserve(parts);
  for (const Sample<Item>& sample : samples) {
    const size_t part = sample.before * parts / total;
    const size_t next = (sample.before + sample.rows) * parts / total;
    if (next != part && borders.size() + 1 < parts) {
      borders.push_back(sample.border);
    }
  }
  return borders;
}

}  // namespace irs::ordering
