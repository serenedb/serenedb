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

#include <cstring>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>

#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

//! A list whose elements live in an ArenaAllocator: decoded wire formats keep
//! their lists in one, so a decoded message is a few arena blocks instead of a
//! vector per list. Appending past its capacity moves it to twice the capacity
//! in the arena, whose old storage is freed with the arena
template<typename T>
class ArenaSpan {
  static_assert(std::is_trivially_destructible<T>::value,
                "arena elements are never destroyed");

 public:
  ArenaSpan() = default;

  static ArenaSpan Allocate(ArenaAllocator& arena, idx_t count) {
    ArenaSpan result;
    if (count == 0) {
      return result;
    }
    result.Grow(arena, UnsafeNumericCast<uint32_t>(count));
    for (idx_t i = 0; i < count; i++) {
      new (result.elements + i) T();
    }
    result.count = UnsafeNumericCast<uint32_t>(count);
    return result;
  }

  void Reserve(ArenaAllocator& arena, idx_t needed) {
    if (count + needed > capacity) {
      Grow(arena, UnsafeNumericCast<uint32_t>(count + needed));
    }
  }

  T& Append(ArenaAllocator& arena) {
    if (count == capacity) {
      Grow(arena, capacity ? capacity * 2 : 1);
    }
    new (elements + count) T();
    return elements[count++];
  }

  void push_back(ArenaAllocator& arena, const T& value) {  // NOLINT
    Append(arena) = value;
  }

  idx_t size() const { return count; }
  bool empty() const { return count == 0; }
  T& operator[](idx_t i) {
    D_ASSERT(i < count);
    return elements[i];
  }
  const T& operator[](idx_t i) const {
    D_ASSERT(i < count);
    return elements[i];
  }
  T* begin() { return elements; }
  T* end() { return elements + count; }
  const T* begin() const { return elements; }
  const T* end() const { return elements + count; }
  T& back() {
    D_ASSERT(count > 0);
    return elements[count - 1];
  }
  const T& back() const {
    D_ASSERT(count > 0);
    return elements[count - 1];
  }

 private:
  void Grow(ArenaAllocator& arena, uint32_t grown) {
    if constexpr (std::is_trivially_copyable<T>::value) {
      if (elements) {
        elements = reinterpret_cast<T*>(arena.ReallocateAligned(
          data_ptr_cast(elements), AlignValue<idx_t>(capacity * sizeof(T)),
          grown * sizeof(T)));
        capacity = grown;
        return;
      }
    }
    auto memory =
      reinterpret_cast<T*>(arena.AllocateAligned(grown * sizeof(T)));
    for (uint32_t i = 0; i < count; i++) {
      new (memory + i) T(std::move(elements[i]));
    }
    elements = memory;
    capacity = grown;
  }

  T* elements = nullptr;
  uint32_t count = 0;
  uint32_t capacity = 0;
};

inline std::string_view ArenaString(ArenaAllocator& arena,
                                    std::string_view value) {
  if (value.empty()) {
    return std::string_view();
  }
  auto memory = char_ptr_cast(arena.Allocate(value.size()));
  memcpy(memory, value.data(), value.size());
  return std::string_view(memory, value.size());
}

}  // namespace duckdb
