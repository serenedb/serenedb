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
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/noncopyable.hpp"

namespace irs {

template<typename T, typename Less = std::less<T>>
class TopKHeap : private util::Noncopyable {
  static_assert(std::is_trivially_copyable_v<T>);

 public:
  TopKHeap(size_t capacity, ArenaAllocator& arena, Less less = {})
    : _less{std::move(less)},
      _items{arena.Allocate<T>(2 * capacity), 2 * capacity},
      _capacity{capacity} {
    SDB_ASSERT(capacity != 0);
    std::ranges::uninitialized_value_construct(_items);
  }

  size_t Capacity() const noexcept { return _capacity; }
  size_t Size() const noexcept { return _size; }
  bool Empty() const noexcept { return _size == 0; }
  bool Full() const noexcept { return _size >= _capacity; }

  const T& Min() const noexcept {
    SDB_ASSERT(_min_offset < _size);
    return _items[_min_offset];
  }

  T& Slot() noexcept {
    SDB_ASSERT(_size < _items.size());
    return _items[_size];
  }

  void Push() {
    const auto last = _size++;
    if (_min_offset == kNone || _less(_items[last], _items[_min_offset])) {
      _min_offset = last;
    }
    if (_size == _items.size()) {
      Trim();
    }
  }

  std::span<T> Finalize() {
    Trim();
    return _items.first(_size);
  }

 private:
  static constexpr size_t kNone = std::numeric_limits<size_t>::max();

  void Trim() {
    if (_size < _capacity) {
      return;
    }
    auto items = _items.first(_size);
    absl::c_nth_element(
      items, items.begin() + (_capacity - 1),
      [this](const T& lhs, const T& rhs) { return _less(rhs, lhs); });
    _size = _capacity;
    _min_offset = _capacity - 1;
  }

  [[no_unique_address]] Less _less;
  std::span<T> _items;
  size_t _size = 0;
  size_t _min_offset = kNone;
  size_t _capacity;
};

}  // namespace irs
