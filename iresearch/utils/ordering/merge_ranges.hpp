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
#include <span>

#include "iresearch/utils/ordering/sorted_merge.hpp"

namespace irs::ordering {

template<typename T, typename KeysOfItems>
class RangeSource {
 public:
  using Item = T;
  using Keys = KeysOfItems;

  RangeSource(std::span<const std::span<T>> ranges, Keys keys)
    : _ranges{ranges}, _keys{keys} {}

  Keys SortKeys() const { return _keys; }
  size_t Inputs() const { return _ranges.size(); }
  size_t Known(size_t range) const { return _ranges[range].size(); }
  const T& At(size_t range, size_t row) const { return _ranges[range][row]; }
  size_t Load(size_t range, size_t, size_t begin, size_t count, T* to) const {
    const size_t size = std::min(count, Known(range) - begin);
    std::copy_n(_ranges[range].data() + begin, size, to);
    return size;
  }

 private:
  std::span<const std::span<T>> _ranges;
  [[no_unique_address]] Keys _keys;
};

template<typename T, typename Keys>
void MergeRanges(std::span<const std::span<T>> ranges, T* to, Keys keys) {
  RangeSource<T, Keys> source{ranges, keys};
  typename SortedMerge<RangeSource<T, Keys>>::Buffers buffers;
  SortedMerge<RangeSource<T, Keys>> merge{source, buffers};
  for (auto rows = merge.Next(); !rows.Empty(); rows = merge.Next()) {
    to = rows.count != 0
           ? std::copy_n(ranges[rows.input].data() + rows.begin, rows.count, to)
           : std::copy_n(rows.items.data(), rows.items.size(), to);
  }
}

}  // namespace irs::ordering
