////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstddef>
#include <type_traits>

#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

template<typename T>
class arena_stl_allocator {  // NOLINT: match stl case
 public:
  using value_type = T;
  using propagate_on_container_copy_assignment = std::true_type;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;

  arena_stl_allocator(ArenaAllocator& arena) noexcept  // NOLINT: implicit
    : _arena{&arena} {}
  template<typename U>
  arena_stl_allocator(  // NOLINT: implicit
    const arena_stl_allocator<U>& other) noexcept
    : _arena{&other.GetAllocator()} {}

  T* allocate(size_t n) {  // NOLINT: match stl case
    _arena->AlignNext();
    return reinterpret_cast<T*>(_arena->Allocate(n * sizeof(T)));
  }
  void deallocate(T*, size_t) noexcept {}  // NOLINT: match stl case

  ArenaAllocator& GetAllocator() const { return *_arena; }

  bool operator==(const arena_stl_allocator&) const = default;

 private:
  ArenaAllocator* _arena;
};

}  // namespace duckdb
