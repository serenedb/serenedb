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
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::containers {

template<typename T>
class TrackedRow {
 public:
  TrackedRow() noexcept = default;

  TrackedRow(TrackedRow&& other) noexcept
    : _data{std::exchange(other._data, nullptr)},
      _size{std::exchange(other._size, 0)},
      _capacity{std::exchange(other._capacity, 0)} {}

  TrackedRow& operator=(TrackedRow&&) = delete;

  ~TrackedRow() { SDB_ASSERT(!_data); }

  size_t size() const noexcept { return _size; }
  bool empty() const noexcept { return _size == 0; }

  T* data() noexcept { return _data; }
  const T* data() const noexcept { return _data; }

  T* begin() noexcept { return _data; }
  T* end() noexcept { return _data + _size; }
  const T* begin() const noexcept { return _data; }
  const T* end() const noexcept { return _data + _size; }

  T& operator[](size_t i) noexcept {
    SDB_ASSERT(i < _size);
    return _data[i];
  }
  const T& operator[](size_t i) const noexcept {
    SDB_ASSERT(i < _size);
    return _data[i];
  }

  T& front() noexcept { return (*this)[0]; }
  const T& front() const noexcept { return (*this)[0]; }
  T& back() noexcept { return (*this)[_size - 1]; }
  const T& back() const noexcept { return (*this)[_size - 1]; }

  template<typename... Args>
  T& emplace_back(TrackedAllocator<> alloc, Args&&... args) {
    if (_size == _capacity) {
      Grow(alloc);
    }
    auto* value = std::construct_at(_data + _size, std::forward<Args>(args)...);
    ++_size;
    return *value;
  }

  void clear() noexcept {
    std::destroy_n(_data, _size);
    _size = 0;
  }

  void Free(TrackedAllocator<> alloc) noexcept {
    clear();
    if (_data) {
      TrackedAllocator<T>{alloc}.deallocate(_data, _capacity);
    }
    _data = nullptr;
    _capacity = 0;
  }

 private:
  void Grow(TrackedAllocator<> alloc) {
    static_assert(std::is_nothrow_move_constructible_v<T>);
    const uint32_t capacity = std::max<uint32_t>(2 * _capacity, 4);
    TrackedAllocator<T> typed{alloc};
    auto* data = typed.allocate(capacity);
    std::uninitialized_move_n(_data, _size, data);
    std::destroy_n(_data, _size);
    if (_data) {
      typed.deallocate(_data, _capacity);
    }
    _data = data;
    _capacity = capacity;
  }

  T* _data = nullptr;
  uint32_t _size = 0;
  uint32_t _capacity = 0;
};

}  // namespace irs::containers
