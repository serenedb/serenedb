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
#include "iresearch/common/arena_containers/arena_ptr.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/utils/shared.hpp"

#include <cstring>
#include <string_view>

namespace duckdb {

struct ArenaChunk {
	ArenaChunk(Allocator &allocator, idx_t size);
	~ArenaChunk();

	AllocatedData data;
	idx_t current_position;
	idx_t maximum_size;
	std::unique_ptr<ArenaChunk> next;
	ArenaChunk *prev;
};

class ArenaAllocator {
public:
	static constexpr const idx_t ARENA_ALLOCATOR_INITIAL_CAPACITY = 2048;
	static constexpr const idx_t ARENA_ALLOCATOR_MAX_CAPACITY = 1ULL << 24ULL; // 16MB

public:
	DUCKDB_API explicit ArenaAllocator(Allocator &allocator, idx_t initial_capacity = ARENA_ALLOCATOR_INITIAL_CAPACITY);
	DUCKDB_API ArenaAllocator(ArenaAllocator &&other);
	DUCKDB_API ~ArenaAllocator();

	data_ptr_t Allocate(idx_t len) {
		D_ASSERT(!head || head->current_position <= head->maximum_size);
		if (!head || head->current_position + len > head->maximum_size) {
			AllocateNewBlock(len);
		}
		D_ASSERT(head->current_position + len <= head->maximum_size);
		auto result = head->data.get() + head->current_position;
		head->current_position += len;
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
		if (head) {
			// move the current position forward so that the next allocation is aligned
			head->current_position = AlignValue<idx_t>(head->current_position);
		}
	}

	//! This shrinks the LAST allocation that was made using the allocator
	//! Note that we can ONLY safely call this method if Allocate has been called previously with a size >= shrink_size
	DUCKDB_API void ShrinkHead(idx_t shrink_size) const {
		D_ASSERT(head && head->current_position >= shrink_size);
		head->current_position -= shrink_size;
	}

	//! Resets the current head and destroys all previous arena chunks
	DUCKDB_API void Reset();
	//! Like Reset, but also destroys the current chunk, so no memory stays allocated
	DUCKDB_API void FreeAll();
	DUCKDB_API void Destroy();
	DUCKDB_API void Move(ArenaAllocator &allocator);

	DUCKDB_API ArenaChunk *GetHead();

	DUCKDB_API bool IsEmpty() const;
	//! Get the total *used* size (not cached)
	DUCKDB_API idx_t SizeInBytes() const;
	//! Get the currently allocated size in bytes (cached, read from "allocated_size")
	DUCKDB_API idx_t AllocationSize() const;

	//! Returns an "Allocator" wrapper for this arena allocator
	Allocator &GetAllocator() {
		return arena_allocator;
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

	string_t MakeString(std::string_view data) {
		if (data.size() <= string_t::INLINE_LENGTH) {
			return string_t{data};
		}
		return CopyLongString(string_t::Safe(data));
	}

	string_t EmptyString(idx_t len) {
		if (len <= string_t::INLINE_LENGTH) {
			return string_t{UnsafeNumericCast<uint32_t>(len)};
		}
		if (len > string_t::MAX_STRING_SIZE) {
			string_t::ThrowTooLarge(len);
		}
		string_t result{UnsafeNumericCast<uint32_t>(len)};
		result.SetPointer(char_ptr_cast(Allocate(len)));
		return result;
	}

	string_t CopyString(string_t value) {
		return value.IsInlined() ? value : CopyLongString(value);
	}

	IRS_NO_INLINE string_t CopyLongString(string_t value) {
		const auto size = value.GetSize();
		auto *copy = char_ptr_cast(Allocate(size));
		std::memcpy(copy, value.GetPointer(), size);
		value.SetPointer(copy);
		return value;
	}

private:
	void AllocateNewBlock(idx_t min_size);

private:
	//! Internal allocator that is used by the arena allocator
	Allocator &allocator;
	idx_t initial_capacity;
	std::unique_ptr<ArenaChunk> head;
	ArenaChunk *tail;
	//! An allocator wrapper using this arena allocator
	Allocator arena_allocator;
	//! The total allocated size
	idx_t allocated_size = 0;
};

} // namespace duckdb
