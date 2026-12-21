//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/allocator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/cleanup/cleanup.h>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/helper.hpp"
#include <memory>
#include <utility>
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
	AllocatedData() noexcept = default;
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
	Allocator GetAllocator() const noexcept;
	bool IsAccounted() const noexcept {
		return static_cast<bool>(budget);
	}
	void Reset();
	DUCKDB_API void Reallocate(idx_t size);

private:
	SharedBudget *budget = nullptr;
	data_ptr_t pointer = nullptr;
	idx_t allocated_size = 0;
};

struct AllocatorBase {
	virtual data_ptr_t AllocateData(idx_t size) = 0;
	virtual void FreeData(data_ptr_t pointer, idx_t size) = 0;

protected:
	~AllocatorBase() = default;
};

class Allocator final : public AllocatorBase {
public:
	// 281TB ought to be enough for anybody
	static constexpr const idx_t MAXIMUM_ALLOC_SIZE = 281474976710656ULL;
	static void CheckAllocationSize(idx_t size) {
		if (!size || size >= MAXIMUM_ALLOC_SIZE) [[unlikely]] {
			ThrowAllocationSizeError(size);
		}
	}

	Allocator() noexcept = default;
	explicit Allocator(SharedBudget *budget_p) noexcept : budget(budget_p) {
	}
	Allocator &operator=(const Allocator &) = delete;
	Allocator(const Allocator &) noexcept = default;

	SharedBudget *Budget() const noexcept {
		return budget;
	}

	DUCKDB_API data_ptr_t AllocateData(idx_t size) final;
	DUCKDB_API void FreeData(data_ptr_t pointer, idx_t size) final;
	DUCKDB_API data_ptr_t ReallocateData(data_ptr_t pointer, idx_t old_size, idx_t new_size);

	AllocatedData Allocate(idx_t size) {
		return AllocatedData(*this, AllocateData(size), size);
	}
	//! Allocate normally, requesting huge-page backing where supported. Advice failure is ignored.
	DUCKDB_API AllocatedData TryAllocateHuge(idx_t size);

	DUCKDB_API static Allocator &DefaultAllocator();
	DUCKDB_API static Allocator &Get(const ClientContext &) {
		return DefaultAllocator();
	}

private:
	data_ptr_t Resize(data_ptr_t pointer, idx_t old_size, idx_t size);
	[[noreturn]] static void ThrowAllocationSizeError(idx_t size);

	SharedBudget *budget = nullptr;
};

inline Allocator AllocatedData::GetAllocator() const noexcept {
	return Allocator {budget};
}

template <class T>
T *AllocateArray(idx_t size) {
	idx_t bytes;
	if (__builtin_mul_overflow(size, sizeof(T), &bytes)) [[unlikely]] {
		throw std::bad_array_new_length();
	}
	return reinterpret_cast<T *>(Allocator::DefaultAllocator().AllocateData(bytes));
}

template <class T>
void DeleteArray(T *ptr, idx_t size) {
	Allocator::DefaultAllocator().FreeData(data_ptr_cast(ptr), size * sizeof(T));
}

template <typename T, typename... ARGS>
T *AllocateObject(ARGS &&... args) {
	auto &allocator = Allocator::DefaultAllocator();
	auto data = allocator.AllocateData(sizeof(T));
	absl::Cleanup release = [&] { allocator.FreeData(data, sizeof(T)); };
	auto *object = new (data) T(std::forward<ARGS>(args)...);
	std::move(release).Cancel();
	return object;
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
	DUCKDB_API static Allocator &Get(ClientContext &context);
	DUCKDB_API static Allocator &Get(DatabaseInstance &db);
};

} // namespace duckdb
