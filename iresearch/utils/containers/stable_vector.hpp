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
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <memory>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::containers {

template<typename T>
class StableVector {
  struct Chunk {
    T* data;
    size_t begin;
    size_t capacity;
  };

 public:
  static constexpr size_t kMaxChunk = 16;

  template<typename V>
  class Iterator {
   public:
    using value_type = std::remove_const_t<V>;
    using difference_type = ptrdiff_t;

    Iterator() noexcept = default;
    Iterator(const Chunk* chunk, size_t index) noexcept
      : _chunk{chunk}, _index{index} {}

    V& operator*() const noexcept {
      return _chunk->data[_index - _chunk->begin];
    }
    V* operator->() const noexcept { return &**this; }

    Iterator& operator++() noexcept {
      if (++_index == _chunk->begin + _chunk->capacity) {
        ++_chunk;
      }
      return *this;
    }

    Iterator operator++(int) noexcept {
      auto copy = *this;
      ++*this;
      return copy;
    }

    bool operator==(const Iterator& other) const noexcept {
      return _index == other._index;
    }

   private:
    const Chunk* _chunk = nullptr;
    size_t _index = 0;
  };

  explicit StableVector(TrackedAllocator<> alloc) noexcept : _alloc{alloc} {}

  StableVector(StableVector&& other) noexcept
    : _chunks{std::move(other._chunks)},
      _size{std::exchange(other._size, 0)},
      _alloc{other._alloc} {}

  StableVector& operator=(StableVector&&) = delete;

  ~StableVector() { clear(); }

  TrackedAllocator<> get_allocator() const noexcept { return _alloc; }

  size_t size() const noexcept { return _size; }
  bool empty() const noexcept { return _size == 0; }

  template<typename Self>
  using Value = std::conditional_t<std::is_const_v<Self>, const T, T>;

  template<typename Self>
  Value<Self>& operator[](this Self& self, size_t i) noexcept {
    SDB_ASSERT(i < self._size);
    return *self.Locate(i);
  }

  template<typename Self>
  Value<Self>& front(this Self& self) noexcept {
    return self[0];
  }

  template<typename Self>
  Value<Self>& back(this Self& self) noexcept {
    return self[self._size - 1];
  }

  template<typename Self>
  Iterator<Value<Self>> begin(this Self& self) noexcept {
    return {self._chunks.data(), 0};
  }

  template<typename Self>
  Iterator<Value<Self>> end(this Self& self) noexcept {
    return {nullptr, self._size};
  }

  void reserve(size_t capacity) {
    if (capacity > Capacity()) {
      AddChunk(capacity - Capacity());
    }
  }

  template<typename... Args>
  T& emplace_back(Args&&... args) {
    if (_size == Capacity()) {
      AddChunk(std::clamp(Capacity(), size_t{1}, kMaxChunk));
    }
    auto* value = std::construct_at(Locate(_size), std::forward<Args>(args)...);
    ++_size;
    return *value;
  }

  void clear() noexcept {
    for (auto& chunk : _chunks) {
      if (chunk.begin < _size) {
        std::destroy_n(chunk.data,
                       std::min(chunk.capacity, _size - chunk.begin));
      }
      TrackedAllocator<T>{_alloc}.deallocate(chunk.data, chunk.capacity);
    }
    _chunks.Free(_alloc);
    _size = 0;
  }

 private:
  size_t Capacity() const noexcept {
    return _chunks.empty() ? 0 : _chunks.back().begin + _chunks.back().capacity;
  }

  T* Locate(size_t i) const noexcept {
    SDB_ASSERT(i < Capacity());
    const auto next = absl::c_upper_bound(
      _chunks, i,
      [](size_t at, const Chunk& chunk) { return at < chunk.begin; });
    const auto& chunk = *std::prev(next);
    return chunk.data + (i - chunk.begin);
  }

  void AddChunk(size_t capacity) {
    TrackedAllocator<T> typed{_alloc};
    auto* data = typed.allocate(capacity);
    absl::Cleanup free = [&] noexcept { typed.deallocate(data, capacity); };
    _chunks.emplace_back(_alloc, Chunk{data, Capacity(), capacity});
    std::move(free).Cancel();
  }

  TrackedBuffer<Chunk> _chunks;
  size_t _size = 0;
  TrackedAllocator<> _alloc;
};

}  // namespace irs::containers
