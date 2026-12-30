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

#include "iresearch/utils/sort/sorted_runs.hpp"

#include <algorithm>

#include "iresearch/utils/debug/assert.hpp"

namespace irs {

SortedRuns::Source::Item SortedRuns::Source::At(size_t input,
                                                size_t row) const {
  return SortKeys().ItemOf(Begin(input) + row);
}

void SortedRuns::Source::Locate(std::span<ordering::InputRows> rows,
                                Item* to) const {
  const Keys keys = SortKeys();
  for (auto& [input, kept, begin, count] : rows) {
    count = std::min(count, Known(input) - begin);
    const size_t first = Begin(input) + begin;
    for (size_t i = 0; i < count; ++i) {
      to[i].row = first + i;
    }
    keys.Prefetch(to, count, 0);
    to += count;
  }
}

void SortedRuns::Source::LoadLocated(std::span<const ordering::InputRows> rows,
                                     Item* items) const {
  size_t count = 0;
  for (const auto& each : rows) {
    count += each.count;
  }
  SortKeys().Load(items, count, 0);
}

void SortedRuns::SortRun() {
  SDB_ASSERT(!_merging);
  const size_t begin = Rows();
  const size_t end = _keys.Rows();
  if (begin == end) {
    return;
  }
  uint32_t* const order = _order.data() + begin;
  if (!KeyColumns::Sorter{_keys}.Sort(begin, end, order)) {
    _keys.Reorder(begin, {order, end - begin});
  }
  for (size_t i = 0; i < end - begin; ++i) {
    order[i] += static_cast<uint32_t>(begin);
  }
  _ends.push_back(end);
}

size_t SortedRuns::Merge(std::span<uint32_t> to) {
  SDB_ASSERT(Rows() == _keys.Rows());
  if (_ends.empty()) {
    return 0;
  }
  if (!_merging) {
    _merging.emplace(_keys.KeyParts(), _ends);
  }
  auto& next = _merging->next;
  size_t size = 0;
  while (size != to.size()) {
    if (next.Empty()) {
      next = _merging->merge.Next();
      if (next.Empty()) {
        break;
      }
    }
    const size_t room = to.size() - size;
    if (next.count != 0) {
      const size_t count = std::min(next.count, room);
      std::copy_n(
        _order.data() + _merging->source.Begin(next.input) + next.begin, count,
        to.data() + size);
      next.begin += count;
      next.count -= count;
      size += count;
    } else {
      const size_t count = std::min(next.items.size(), room);
      for (size_t i = 0; i < count; ++i) {
        to[size + i] = _order[next.items[i].row];
      }
      next.items = next.items.subspan(count);
      size += count;
    }
  }
  return size;
}

}  // namespace irs
