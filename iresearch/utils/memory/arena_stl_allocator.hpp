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

#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

template<typename T>
class arena_stl_allocator {  // NOLINT: match stl case
 public:
  //! Typedefs
  typedef T value_type;
  typedef std::size_t size_type;
  typedef std::ptrdiff_t difference_type;
  typedef value_type& reference;
  typedef const value_type& const_reference;
  typedef value_type* pointer;
  typedef const value_type* const_pointer;

  //! Propagation traits
  using propagate_on_container_copy_assignment = std::true_type;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;
  using is_always_equal = std::false_type;

  //! Rebind
  template<typename U>
  struct rebind {
    using other = arena_stl_allocator<U>;
  };

 public:
  arena_stl_allocator(
    ArenaAllocator&
      arena_allocator_p) noexcept  // NOLINT: allow implicit conversion
    : arena_allocator(arena_allocator_p) {}
  template<typename U>
  arena_stl_allocator(const arena_stl_allocator<U>&
                        other) noexcept  // NOLINT: allow implicit conversion
    : arena_allocator(other.GetAllocator()) {}

 public:
  pointer allocate(size_type n) {  // NOLINT: match stl case
    arena_allocator.get().AlignNext();
    return reinterpret_cast<pointer>(
      arena_allocator.get().Allocate(n * sizeof(T)));
  }

  void deallocate(pointer p, size_type n) noexcept {  // NOLINT: match stl case
  }

  template<typename U, typename... Args>
  void construct(U* p, Args&&... args) {  // NOLINT: match stl case
    ::new (p) U(std::forward<Args>(args)...);
  }

  template<typename U>
  void destroy(U* p) noexcept {  // NOLINT: match stl case
    p->~U();
  }

  pointer address(reference x) const {  // NOLINT: match stl case
    return &x;
  }

  const_pointer address(const_reference x) const {  // NOLINT: match stl case
    return &x;
  }

  ArenaAllocator& GetAllocator() const { return arena_allocator.get(); }

 public:
  bool operator==(const arena_stl_allocator& other) const noexcept {
    return RefersToSameObject(arena_allocator, other.arena_allocator);
  }

 private:
  //! Need to use std::reference_wrapper because "reference" is already a
  //! typedef
  std::reference_wrapper<ArenaAllocator> arena_allocator;
};

}  // namespace duckdb
