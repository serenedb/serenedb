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

#include <absl/base/config.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <duckdb/common/helper.hpp>
#include <duckdb/storage/arena_allocator.hpp>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

#ifdef ABSL_HAVE_ADDRESS_SANITIZER
inline constexpr bool kArenaRewindFrees = true;
#else
inline constexpr bool kArenaRewindFrees = false;
#endif

class MemoryArena {
 public:
  static constexpr size_t kAlignment = 8;

  explicit MemoryArena(TrackedAllocator<> alloc)
    : _allocator{DuckAllocator(alloc)}, _arena{_allocator} {}

  MemoryArena(const MemoryArena&) = delete;
  MemoryArena& operator=(const MemoryArena&) = delete;

  void* Allocate(size_t bytes, size_t alignment) {
    SDB_ASSERT(std::has_single_bit(alignment));
    if (alignment <= kAlignment) {
      return _arena.AllocateAligned(bytes);
    }
    size_t space = bytes + alignment - kAlignment;
    void* p = _arena.AllocateAligned(space);
    return std::align(alignment, bytes, p, space);
  }

  template<typename T>
  T* Allocate(size_t count) {
    return static_cast<T*>(Allocate(count * sizeof(T), alignof(T)));
  }

  void ShrinkLast(size_t bytes) noexcept {
    _arena.ShrinkHead(duckdb::AlignValue<duckdb::idx_t>(bytes));
  }

  template<typename Base, typename Derived = Base, typename... Args>
  memory::managed_ptr<Base> Make(Args&&... args) {
    using Object = memory::OnArena<Derived>;
    return memory::make_managed_at<Base, Derived>(
      Allocate(sizeof(Object), alignof(Object)), std::forward<Args>(args)...);
  }

  void Rewind() noexcept {
    if constexpr (kArenaRewindFrees) {
      _arena.FreeAll();
    } else {
      _arena.Reset();
    }
  }

 private:
  duckdb::Allocator _allocator;
  duckdb::ArenaAllocator _arena;
};

// NOLINTBEGIN
template<typename T>
class ArenaStlAllocator {
 public:
  using value_type = T;
  using propagate_on_container_copy_assignment = std::true_type;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;
  using is_always_equal = std::false_type;

  ArenaStlAllocator(MemoryArena& arena) noexcept : _arena{&arena} {}

  template<typename U>
  ArenaStlAllocator(const ArenaStlAllocator<U>& other) noexcept
    : _arena{&other.Arena()} {}

  T* allocate(size_t n) { return _arena->Allocate<T>(n); }

  void deallocate(T*, size_t) noexcept {}

  MemoryArena& Arena() const noexcept { return *_arena; }

  friend bool operator==(const ArenaStlAllocator& lhs,
                         const ArenaStlAllocator& rhs) noexcept {
    return lhs._arena == rhs._arena;
  }

 private:
  MemoryArena* _arena;
};
// NOLINTEND

namespace memory {

template<typename T>
using ArenaVector = std::vector<T, ArenaStlAllocator<T>>;

}  // namespace memory

enum class ArenaKind : uint8_t {
  Query,
  Plan,
};

template<ArenaKind>
class ArenaMemory {
 public:
  ArenaMemory() : _objects{Allocator()}, _scratch{Allocator()} {}
  explicit ArenaMemory(TrackedAllocator<> account)
    : _budget{account}, _objects{Allocator()}, _scratch{Allocator()} {}

  ArenaMemory(const ArenaMemory&) = delete;
  ArenaMemory& operator=(const ArenaMemory&) = delete;

  template<typename Base, typename Derived = Base, typename... Args>
  memory::managed_ptr<Base> Make(Args&&... args) {
    return _objects.Make<Base, Derived>(std::forward<Args>(args)...);
  }

  MemoryArena& Arena() noexcept { return _objects; }

  MemoryArena& Scratch() noexcept { return _scratch; }

  TrackedAllocator<> Allocator() noexcept {
    return TrackedAllocator<>{_budget};
  }

  void Rewind() noexcept {
    _objects.Rewind();
    _scratch.Rewind();
  }

 private:
  LocalBudget _budget;
  MemoryArena _objects;
  MemoryArena _scratch;
};

using QueryMemory = ArenaMemory<ArenaKind::Query>;
using PlanMemory = ArenaMemory<ArenaKind::Plan>;

}  // namespace irs
