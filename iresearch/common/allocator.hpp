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
#include <memory>
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"

namespace duckdb {
class Allocator;
class AttachedDatabase;
class ClientContext;
class DatabaseInstance;
class ExecutionContext;
class ThreadContext;

class AllocatedData {
public:
	DUCKDB_API AllocatedData();
	DUCKDB_API AllocatedData(Allocator &allocator, data_ptr_t pointer, idx_t allocated_size);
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
	optional_ptr<Allocator> GetAllocator() const {
		return allocator;
	}
	void Reset();
	DUCKDB_API void Reallocate(idx_t size);

private:
	optional_ptr<Allocator> allocator;
	data_ptr_t pointer;
	idx_t allocated_size;
};

class Allocator {
public:
	// 281TB ought to be enough for anybody
	static constexpr const idx_t MAXIMUM_ALLOC_SIZE = 281474976710656ULL;

	Allocator() noexcept : budget(gUnlimitedBudget) {
	}
	explicit Allocator(BudgetRef budget_p) noexcept : budget(budget_p) {
	}
	Allocator(const Allocator &) = delete;
	Allocator &operator=(const Allocator &) = delete;

	BudgetRef Budget() const noexcept {
		return budget;
	}

	DUCKDB_API data_ptr_t AllocateData(idx_t size);
	DUCKDB_API void FreeData(data_ptr_t pointer, idx_t size);
	DUCKDB_API data_ptr_t ReallocateData(data_ptr_t pointer, idx_t old_size, idx_t new_size);

	AllocatedData Allocate(idx_t size) {
		return AllocatedData(*this, AllocateData(size), size);
	}
	//! Allocate normally, requesting huge-page backing where supported. Advice failure is ignored.
	DUCKDB_API AllocatedData TryAllocateHuge(idx_t size);

	static Allocator &Get(ClientContext &) {
		return DefaultAllocator();
	}
	static Allocator &Get(DatabaseInstance &) {
		return DefaultAllocator();
	}

	DUCKDB_API static Allocator &DefaultAllocator();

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

	bool IsCounted() const noexcept {
		return budget != BudgetRef(gUnlimitedBudget);
	}

	BudgetRef budget;
};

template <class T>
T *AllocateArray(idx_t size) {
	return (T *)Allocator::DefaultAllocator().AllocateData(size * sizeof(T));
}

template <class T>
void DeleteArray(T *ptr, idx_t size) {
	Allocator::DefaultAllocator().FreeData(data_ptr_cast(ptr), size * sizeof(T));
}

template <typename T, typename... ARGS>
T *AllocateObject(ARGS &&... args) {
	auto data = Allocator::DefaultAllocator().AllocateData(sizeof(T));
	return new (data) T(std::forward<ARGS>(args)...);
}

template <typename T>
void DestroyObject(T *ptr) {
	ptr->~T();
	Allocator::DefaultAllocator().FreeData(data_ptr_cast(ptr), sizeof(T));
}

//! The BufferAllocator charges its allocations to the buffer pool. This makes the pool aware of the memory usage,
//! allowing it to potentially free other blocks to make space in memory.
//! Note that there is a cost to doing so (several atomic operations will be performed on allocation/free).
//! As such this class should be used primarily for larger allocations.
struct BufferAllocator {
	DUCKDB_API static Allocator &Get();
	static Allocator &Get(ClientContext &) {
		return Get();
	}
	static Allocator &Get(DatabaseInstance &) {
		return Get();
	}
};

} // namespace duckdb
