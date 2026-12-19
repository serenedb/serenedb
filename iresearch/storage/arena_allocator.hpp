//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/arena_allocator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/types/string.hpp"
#include "iresearch/common/arena_containers/arena_ptr.hpp"

#include <sanitizer/asan_interface.h>

namespace duckdb {

struct alignas(16) ArenaChunk {
	ArenaChunk *next;
	idx_t maximum_size;
	idx_t used;

	data_ptr_t Data() {
		return data_ptr_cast(this + 1);
	}
};

class ArenaAllocator final : public AllocatorBase {
public:
	static constexpr const idx_t ARENA_ALLOCATOR_INITIAL_CAPACITY = 2048;
	static constexpr const idx_t ARENA_ALLOCATOR_MAX_CAPACITY = 1ULL << 24ULL; // 16MB

public:
	DUCKDB_API explicit ArenaAllocator(Allocator &allocator, idx_t initial_capacity = ARENA_ALLOCATOR_INITIAL_CAPACITY);
	DUCKDB_API ~ArenaAllocator();
	ArenaAllocator(const ArenaAllocator &) = delete;
	ArenaAllocator &operator=(const ArenaAllocator &) = delete;

	data_ptr_t AllocateData(idx_t size) final {
		return Allocate(size);
	}
	void FreeData(data_ptr_t, idx_t) final {
	}

	data_ptr_t Allocate(idx_t len) {
		if (len > static_cast<idx_t>(end - position)) [[unlikely]] {
			AllocateNewBlock(len);
		}
		auto result = position;
		position += len;
		ASAN_UNPOISON_MEMORY_REGION(result, len);
		return result;
	}
	//! Resize in place when possible, otherwise copy into this arena. The source may belong to another live arena.
	//! Equal sizes return the source unchanged.
	DUCKDB_API data_ptr_t Reallocate(data_ptr_t pointer, idx_t old_size, idx_t size);

	data_ptr_t AllocateAligned(idx_t size) {
		AlignNext();
		return Allocate(AlignValue<idx_t>(size));
	}
	DUCKDB_API data_ptr_t ReallocateAligned(data_ptr_t pointer, idx_t old_size, idx_t size);

	//! Increment the internal cursor (if required) so the next allocation is guaranteed to be aligned to 8 bytes
	void AlignNext() {
		const auto cursor = reinterpret_cast<uintptr_t>(position);
		if (!ValueIsAligned(cursor)) [[unlikely]] {
			// move the current position forward so that the next allocation is aligned
			position += AlignValue(cursor) - cursor;
		}
	}

	//! This shrinks the LAST allocation that was made using the allocator
	//! Note that we can ONLY safely call this method if Allocate has been called previously with a size >= shrink_size
	void ShrinkHead(idx_t shrink_size) {
		D_ASSERT(shrink_size == 0 || (head && static_cast<idx_t>(position - head->Data()) >= shrink_size));
		position -= shrink_size;
	}

	//! Resets the current head and destroys all previous arena chunks
	void Reset() {
		if (!head) {
			return;
		}
		if (head->next) [[unlikely]] {
			FreeOlderChunks();
		}
		position = head->Data();
		ASAN_POISON_MEMORY_REGION(position, head->maximum_size);
	}
	//! Like Reset, but also destroys the current chunk, so no memory stays allocated
	DUCKDB_API void FreeAll();
	DUCKDB_API void Destroy();
	DUCKDB_API void Move(ArenaAllocator &allocator);

	ArenaChunk *GetHead() {
		return head;
	}
	const_data_ptr_t GetPosition() const {
		return position;
	}

	bool IsEmpty() const {
		return !head;
	}
	//! Get the total *used* size (not cached)
	DUCKDB_API idx_t SizeInBytes() const;
	//! Get the currently allocated size in bytes (cached, read from "allocated_size")
	idx_t AllocationSize() const {
		return allocated_size;
	}

	template <class T, class... ARGS>
	T *Make(ARGS &&... args) {
		auto mem = AllocateAligned(sizeof(T));
		return new (mem) T(std::forward<ARGS>(args)...);
	}

	template <class T, class... ARGS>
	arena_ptr<T> MakePtr(ARGS &&... args) {
		return arena_ptr<T>(Make<T>(std::forward<ARGS>(args)...));
	}

	template <class T, class... ARGS>
	arena_ptr<T> MakeUnsafePtr(ARGS &&... args) {
		return arena_ptr<T>(Make<T>(std::forward<ARGS>(args)...));
	}

	String MakeString(const char *data, const size_t len) {
		data_ptr_t mem = nullptr;

		D_ASSERT(len < NumericLimits<uint32_t>::Maximum());
		const auto size = static_cast<uint32_t>(len);
		if (!String::CanBeInlined(size)) {
			// If the string can't be inlined, we allocate it on the arena allocator
			mem = AllocateAligned(sizeof(char) * size + 1); // +1 for null terminator
			memcpy(mem, data, size);
			mem[size] = '\0';
		}

		return String::Reference(mem ? reinterpret_cast<char *>(mem) : data, size);
	}

	String MakeString(const std::string &data) {
		return MakeString(data.c_str(), data.size());
	}

private:
	void AllocateNewBlock(idx_t min_size);
	void FreeChunks(ArenaChunk *chunk);
	void FreeOlderChunks();

private:
	alignas(16) inline static data_t EMPTY[1];

	data_ptr_t position = EMPTY;
	data_ptr_t end = EMPTY;
	ArenaChunk *head = nullptr;
	//! The total allocated size
	idx_t allocated_size = 0;
	//! Internal allocator that is used by the arena allocator
	Allocator &allocator;
	idx_t initial_capacity;
};

} // namespace duckdb
