#pragma once

// Wrapper around SGL that injects the DuckDB assert macro
#include "iresearch/common/assert.hpp"
#define SGL_ASSERT(x) D_ASSERT(x)
#include "iresearch/spatial/sgl/sgl.hpp"

#include "iresearch/utils/arena_allocator.hpp"

namespace duckdb {

// sgl::allocator that uses an irs::ArenaAllocator to allocate memory
class GeometryAllocator final : public sgl::allocator {
public:
	explicit GeometryAllocator(irs::ArenaAllocator &arena_p) : arena(arena_p) {
	}

	void *alloc(size_t size) override {
		return arena.AllocateAligned(size);
	}
	void dealloc(void *ptr, size_t size) override {
		arena.Shrink(ptr, size, 0);
	}
	void *realloc(void *ptr, size_t old_size, size_t new_size) override {
		return arena.Reallocate(ptr, old_size, new_size);
	}

private:
	irs::ArenaAllocator &arena;
};

} // namespace duckdb