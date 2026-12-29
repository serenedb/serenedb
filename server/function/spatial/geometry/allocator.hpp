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
#include "server/function/spatial/geometry/sgl.hpp"

namespace duckdb {

// sgl::allocator that uses a DuckDB ArenaAllocator to allocate memory
class GeometryAllocator final : public sgl::allocator {
 public:
  explicit GeometryAllocator(ArenaAllocator& arena_p) : arena(arena_p) {}

  void* alloc(size_t size) override { return arena.AllocateAligned(size); }
  void dealloc(void* ptr, size_t size) override {
    arena.ReallocateAligned(data_ptr_cast(ptr), size, 0);
  }
  void* realloc(void* ptr, size_t old_size, size_t new_size) override {
    return arena.ReallocateAligned(data_ptr_cast(ptr), old_size, new_size);
  }

 private:
  ArenaAllocator& arena;
};

}  // namespace duckdb
