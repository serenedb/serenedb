/**
 * Copyright (c) 2016-present, Facebook, Inc.
 * All rights reserved.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <new>
#include <vector>

namespace fasttext {

struct MemoryAllocator {
  void* (*allocate)(void* opaque, size_t size) = nullptr;
  void (*deallocate)(void* opaque, void* ptr, size_t size) = nullptr;
  void* opaque = nullptr;
};

template <typename T>
struct MemoryStlAllocator {
  using value_type = T;

  MemoryStlAllocator() noexcept = default;
  explicit MemoryStlAllocator(const MemoryAllocator& memory) noexcept
      : memory(memory) {}
  template <typename U>
  MemoryStlAllocator(const MemoryStlAllocator<U>& other) noexcept
      : memory(other.memory) {}

  T* allocate(size_t n) {
    const size_t bytes = n * sizeof(T);
    if (memory.allocate == nullptr) {
      return static_cast<T*>(::operator new(bytes));
    }
    void* p = memory.allocate(memory.opaque, bytes);
    if (p == nullptr) {
      throw std::bad_alloc();
    }
    return static_cast<T*>(p);
  }

  void deallocate(T* p, size_t n) noexcept {
    if (memory.deallocate == nullptr) {
      ::operator delete(p);
      return;
    }
    memory.deallocate(memory.opaque, p, n * sizeof(T));
  }

  template <typename U>
  bool operator==(const MemoryStlAllocator<U>& other) const noexcept {
    return memory.allocate == other.memory.allocate &&
        memory.deallocate == other.memory.deallocate &&
        memory.opaque == other.memory.opaque;
  }

  MemoryAllocator memory;
};

template <typename T>
using AllocatedVector = std::vector<T, MemoryStlAllocator<T>>;

using Ids = AllocatedVector<int32_t>;

} // namespace fasttext
