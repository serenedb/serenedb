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
#include <span>

#include "iresearch/utils/ordering/merge_two.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/sorted_merge.hpp"

namespace irs::ordering {

template<typename Less>
struct ComparedKeys : OneWordKeys {
  static constexpr bool kOnlyCompared = true;

  [[no_unique_address]] Less less;

  explicit ComparedKeys(Less compare) : less{compare} {}

  template<typename T>
  uint64_t Word(const T&, size_t) const {
    return 0;
  }

  bool LastForAll(size_t) const { return false; }

  Less LessFrom(size_t) const { return less; }
};

template<typename T, typename KeysOfItems>
class RangeSource {
 public:
  using Item = T;
  using Keys = KeysOfItems;

  RangeSource(std::span<const SortedRange<T>> ranges, Keys keys, size_t depth)
    : _ranges{ranges}, _keys{keys}, _depth{depth} {}

  Keys SortKeys() const { return _keys; }
  size_t Depth() const { return _depth; }
  size_t Inputs() const { return _ranges.size(); }
  size_t Known(size_t range) const { return _ranges[range].Size(); }
  bool Ended(size_t) const { return true; }
  const T* Row(size_t range, size_t row) const {
    return _ranges[range].next + row;
  }
  const T& At(size_t range, size_t row) const { return *Row(range, row); }
  size_t Load(size_t range, size_t, size_t begin, size_t count, T* to) const {
    const size_t size = std::min(count, Known(range) - begin);
    detail::CopyItems(to, Row(range, begin), size);
    return size;
  }
  bool Continues(const T&, const T&) const { return false; }

 private:
  std::span<const SortedRange<T>> _ranges;
  [[no_unique_address]] Keys _keys;
  size_t _depth;
};

template<typename T, typename Keys>
void MergeRanges(std::span<const SortedRange<T>> ranges, T* to, Keys keys,
                 size_t depth) {
  RangeSource<T, Keys> source{ranges, keys, depth};
  SortedMerge<RangeSource<T, Keys>> merge{source};
  merge.Run(
    [&](size_t range, size_t begin, size_t count) {
      detail::CopyItems(to, source.Row(range, begin), count);
      to += count;
    },
    [&](std::span<const T> items) {
      detail::CopyItems(to, items.data(), items.size());
      to += items.size();
    });
}

}  // namespace irs::ordering
