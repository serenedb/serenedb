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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::ordering {

enum class AmongEqual : uint8_t {
  First,
  Last,
};

template<AmongEqual Place = AmongEqual::First, typename T, typename Better>
void ReplaceWorst(std::span<T> worst_first, const T& item, Better better) {
  const size_t k = worst_first.size();
  size_t at = 0;
  for (size_t child = 1; child < k; child = 2 * at + 1) {
    child +=
      child + 1 < k && better(worst_first[child], worst_first[child + 1]);
    if (Place == AmongEqual::Last ? better(worst_first[child], item)
                                  : !better(item, worst_first[child])) {
      break;
    }
    worst_first[at] = worst_first[child];
    at = child;
  }
  worst_first[at] = item;
}

template<typename T, typename Better, typename Visit>
void VisitBest(std::span<T> items, size_t sorted_at_once, Better better,
               const Visit& visit) {
  SDB_ASSERT(sorted_at_once != 0);
  while (!items.empty()) {
    const auto best = items.first(std::min(items.size(), sorted_at_once));
    Select(items.data(), items.size(), best.size(), better);
    UnstableSort(best, better);
    for (const T& item : best) {
      if (!visit(item)) {
        return;
      }
    }
    items = items.subspan(best.size());
  }
}

template<typename T, typename Better>
size_t TakeBest(T* values, size_t size, size_t k, const T& value,
                Better better) {
  if (size == k) {
    ReplaceWorst(std::span{values, k}, value, better);
    return k;
  }
  values[size] = value;
  if (++size == k) {
    std::make_heap(values, values + k, better);
  }
  return size;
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
    const size_t size = _values.size();
    if (size != _k) {
      _values.emplace_back();
    }
    TakeBest(_values.data(), size, _k, value, _better);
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
  TrackedVector<T> _values;
};

template<typename T, typename Better = std::greater<>>
class BestValues {
 public:
  BestValues() = default;
  explicit BestValues(size_t k, bool are_distinct = false)
    : _k{k}, _cut_at{k}, _are_distinct{are_distinct} {}

  size_t K() const { return _k; }

  void Restart(size_t k) {
    _k = k;
    _cut_at = k;
    _knows_worst = false;
    _values.clear();
  }

  void Add(const T& value) {
    SDB_ASSERT(_k != 0);
    if (_knows_worst && !_better(value, _values[_k - 1])) {
      return;
    }
    _values.push_back(value);
    if (_values.size() == _cut_at) {
      Cut();
    }
  }

  void Add(const BestValues& other) {
    for (const T& value : other._values) {
      Add(value);
    }
  }

  const T* KnownWorst() const {
    return _knows_worst ? &_values[_k - 1] : nullptr;
  }

  const T* Worst() {
    if (AddedSinceCut() != 0) {
      Cut();
    }
    return KnownWorst();
  }

  const T* NearWorst() {
    constexpr size_t kMostMissedShare = 8;
    if (kMostMissedShare * AddedSinceCut() >= _k) {
      Cut();
    }
    return KnownWorst();
  }

 private:
  size_t AddedSinceCut() const { return _values.size() + _k - _cut_at; }

  void Cut() {
    if (_are_distinct) {
      UnstableSort(std::span{_values}, _better);
      const auto repeated = std::ranges::unique(_values);
      _values.erase(repeated.begin(), repeated.end());
    }
    if (_values.size() >= _k) {
      if (!_are_distinct) {
        Select(_values.data(), _values.size(), _k - 1, _better);
      }
      _values.erase(_values.begin() + _k, _values.end());
      _knows_worst = true;
    }
    _cut_at = _values.size() + _k;
  }

  size_t _k = 0;
  size_t _cut_at = 0;
  bool _are_distinct = false;
  bool _knows_worst = false;
  [[no_unique_address]] Better _better;
  TrackedVector<T> _values;
};

}  // namespace irs::ordering
