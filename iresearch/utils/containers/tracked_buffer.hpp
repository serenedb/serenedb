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

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::containers {

template<typename T>
class TrackedBuffer {
 public:
  TrackedBuffer() noexcept = default;

  TrackedBuffer(TrackedBuffer&& other) noexcept
    : _data{std::exchange(other._data, nullptr)},
      _size{std::exchange(other._size, 0)},
      _capacity{std::exchange(other._capacity, 0)} {}

  TrackedBuffer& operator=(TrackedBuffer&&) = delete;

  ~TrackedBuffer() { SDB_ASSERT(!_data); }

  size_t size() const noexcept { return _size; }
  size_t capacity() const noexcept { return _capacity; }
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
      Reserve(alloc, size_t{_size} + 1, _size);
    }
    auto* value = std::construct_at(_data + _size, std::forward<Args>(args)...);
    ++_size;
    return *value;
  }

  T* Append(TrackedAllocator<> alloc, size_t count) {
    static_assert(std::is_trivially_copyable_v<T>);
    if (count > _capacity - _size) [[unlikely]] {
      Reserve(alloc, size_t{_size} + count, _size);
    }
    return _data + std::exchange(_size, _size + static_cast<uint32_t>(count));
  }

  void Resize(TrackedAllocator<> alloc, size_t size) {
    if (size > _capacity) {
      Reserve(alloc, size, _size);
    }
    if (size > _size) {
      std::uninitialized_value_construct_n(_data + _size, size - _size);
    } else {
      std::destroy(_data + size, _data + _size);
    }
    _size = static_cast<uint32_t>(size);
  }

  template<typename Write>
  void Overwrite(TrackedAllocator<> alloc, size_t bound, Write&& write) {
    static_assert(std::is_trivially_copyable_v<T>);
    if (bound > _capacity) {
      Reserve(alloc, bound, 0);
    }
    const size_t size = write(_data);
    SDB_ASSERT(size <= bound);
    _size = static_cast<uint32_t>(size);
  }

  void Truncate(size_t size) noexcept {
    SDB_ASSERT(size <= _size);
    std::destroy(_data + size, _data + _size);
    _size = static_cast<uint32_t>(size);
  }

  void clear() noexcept { Truncate(0); }

  void Free(TrackedAllocator<> alloc) noexcept {
    clear();
    if (_data) {
      TrackedAllocator<T>{alloc}.deallocate(_data, _capacity);
    }
    _data = nullptr;
    _capacity = 0;
  }

 private:
  static constexpr size_t kMaxCapacity = std::numeric_limits<uint32_t>::max();

  void Reserve(TrackedAllocator<> alloc, size_t needed, uint32_t keep) {
    static_assert(std::is_nothrow_move_constructible_v<T>);
    if (needed > kMaxCapacity) [[unlikely]] {
      ThrowAllocationFailure("buffer capacity exceeds 2^32 elements");
    }
    const auto capacity = static_cast<uint32_t>(std::min(
      std::max({needed, 2 * size_t{_capacity}, size_t{4}}), kMaxCapacity));
    TrackedAllocator<T> typed{alloc};
    auto* data = typed.allocate(capacity);
    std::uninitialized_move_n(_data, keep, data);
    std::destroy_n(_data, _size);
    if (_data) {
      typed.deallocate(_data, _capacity);
    }
    _data = data;
    _size = keep;
    _capacity = capacity;
  }

  T* _data = nullptr;
  uint32_t _size = 0;
  uint32_t _capacity = 0;
};

template<typename T, typename... Args>
T& EmplaceTracked(TrackedBuffer<T*>& owned, TrackedAllocator<> alloc,
                  Args&&... args) {
  auto*& slot = owned.emplace_back(alloc, nullptr);
  absl::Cleanup drop = [&] noexcept { owned.Truncate(owned.size() - 1); };
  slot = NewTracked<T>(alloc, std::forward<Args>(args)...);
  std::move(drop).Cancel();
  return *slot;
}

template<typename T>
void FreeTracked(TrackedBuffer<T*>& owned, TrackedAllocator<> alloc) noexcept {
  for (auto* p : owned) {
    DeleteTracked(alloc, p);
  }
  owned.Free(alloc);
}

}  // namespace irs::containers
