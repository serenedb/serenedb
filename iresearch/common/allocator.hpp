//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/allocator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/utils/tracked.hpp"

#include <optional>

namespace duckdb {
class AttachedDatabase;
class ClientContext;
class DatabaseInstance;
class ExecutionContext;
class ThreadContext;

class AllocatedData {
public:
	DUCKDB_API AllocatedData();
	DUCKDB_API AllocatedData(irs::TrackedAllocator<> allocator, idx_t size);
	DUCKDB_API AllocatedData(irs::TrackedAllocator<> allocator, data_ptr_t pointer, idx_t allocated_size);
	AllocatedData(data_ptr_t pointer, idx_t allocated_size) noexcept
	    : pointer(pointer), allocated_size(allocated_size) {
	}
	DUCKDB_API ~AllocatedData();
	// disable copy constructors
	AllocatedData(const AllocatedData &other) = delete;
	AllocatedData &operator=(const AllocatedData &) = delete;
	//! enable move constructors
	DUCKDB_API AllocatedData(AllocatedData &&other) noexcept;
	DUCKDB_API AllocatedData &operator=(AllocatedData &&) noexcept;

	data_ptr_t get() { // NOLINT: matching std style
		return pointer;
	}
	const_data_ptr_t get() const { // NOLINT: matching std style
		return pointer;
	}
	idx_t GetSize() const {
		return allocated_size;
	}
	bool IsSet() {
		return pointer;
	}
	std::optional<irs::TrackedAllocator<>> GetAllocator() const {
		return allocator;
	}
	void Reset();
	DUCKDB_API void Reallocate(idx_t size);

	//! Allocate normally, requesting huge-page backing where supported. Advice failure is ignored.
	DUCKDB_API static AllocatedData TryAllocateHuge(irs::TrackedAllocator<> allocator, idx_t size);

private:
	std::optional<irs::TrackedAllocator<>> allocator;
	data_ptr_t pointer;
	idx_t allocated_size;
};

class Allocator {
public:
	static irs::TrackedAllocator<> Get(ClientContext &context);
	static irs::TrackedAllocator<> Get(DatabaseInstance &db);

	static bool SupportsFlush();
	static optional_idx DecayDelay();
	static void ThreadFlush(bool allocator_background_threads, idx_t threshold, idx_t thread_count);
	static void ThreadIdle();
	static void FlushAll();
	static optional_idx UnpurgedBytes();
	static void SetBackgroundThreads(bool enable);

private:
	//! Returns free memory in the system heap (glibc) to the OS via malloc_trim, rate-limited to once
	//! per 100ms. No-op on non-glibc platforms. Shared by the flush paths of both allocator backends.
	static void MallocTrim(idx_t pad);
};

template <class T>
T *AllocateArray(idx_t size) {
	return (T *)irs::GlobalAccount().AllocateData(size * sizeof(T));
}

template <class T>
void DeleteArray(T *ptr, idx_t size) {
	irs::GlobalAccount().FreeData(data_ptr_cast(ptr), size * sizeof(T));
}

template <typename T, typename... ARGS>
T *AllocateObject(ARGS &&... args) {
	auto data = irs::GlobalAccount().AllocateData(sizeof(T));
	return new (data) T(std::forward<ARGS>(args)...);
}

template <typename T>
void DestroyObject(T *ptr) {
	ptr->~T();
	irs::GlobalAccount().FreeData(data_ptr_cast(ptr), sizeof(T));
}

//! The BufferAllocator is a wrapper around the global allocator class that sends any allocations made through the
//! buffer manager. This makes the buffer manager aware of the memory usage, allowing it to potentially free
//! other blocks to make space in memory.
//! Note that there is a cost to doing so (several atomic operations will be performed on allocation/free).
//! As such this class should be used primarily for larger allocations.
struct BufferAllocator {
	DUCKDB_API static irs::TrackedAllocator<> Get(ClientContext &context);
	DUCKDB_API static irs::TrackedAllocator<> Get(DatabaseInstance &db);
};

} // namespace duckdb
