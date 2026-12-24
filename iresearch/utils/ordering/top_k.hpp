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

#include <absl/algorithm/container.h>

#include <cstddef>
#include <functional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

namespace irs::ordering {

template<typename T, typename Better>
void ReplaceWorst(std::span<T> worst_first, const T& item, Better better) {
  const size_t k = worst_first.size();
  size_t at = 0;
  for (size_t child = 1; child < k; child = 2 * at + 1) {
    child +=
      child + 1 < k && better(worst_first[child], worst_first[child + 1]);
    if (!better(item, worst_first[child])) {
      break;
    }
    worst_first[at] = worst_first[child];
    at = child;
  }
  worst_first[at] = item;
}

template<typename T, typename Better = std::greater<>>
class TopValues {
 public:
  explicit TopValues(size_t k, Better better = {}) : _k{k}, _better{better} {
    SDB_ASSERT(k != 0);
  }

  void Restart(size_t k) {
    SDB_ASSERT(k != 0);
    _k = k;
    _values.clear();
  }

  bool Full() const { return _values.size() == _k; }
  size_t Size() const { return _values.size(); }
  const T& Worst() const {
    SDB_ASSERT(Full());
    return _values.front();
  }

  bool Admits(const T& value) const {
    return !Full() || _better(value, Worst());
  }

  void Take(const T& value) {
    if (Full()) {
      ReplaceWorst(std::span{_values}, value, _better);
      return;
    }
    _values.push_back(value);
    if (Full()) {
      absl::c_make_heap(_values, _better);
    }
  }

  bool Push(const T& value) {
    if (!Admits(value)) {
      return false;
    }
    Take(value);
    return true;
  }

  std::span<const T> Values() const { return _values; }

  std::span<const T> Finish() {
    UnstableSort(std::span{_values}, _better);
    return _values;
  }

 private:
  size_t _k;
  [[no_unique_address]] Better _better;
  std::vector<T> _values;
};

}  // namespace irs::ordering
