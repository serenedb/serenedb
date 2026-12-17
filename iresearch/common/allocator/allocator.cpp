#include "iresearch/common/allocator.hpp"

#include <array>
#include "iresearch/common/assert.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

#include <cstdint>

#if defined(__linux__) && INTPTR_MAX == INT64_MAX
#include <cinttypes>
#include <cstdio>
#include <sys/mman.h>
#include <unistd.h>
#endif

#if defined(__GLIBC__) && !defined(DUCKDB_ENABLE_JEMALLOC)
#include <malloc.h>
#endif

#ifdef DUCKDB_DEBUG_ALLOCATION
#include <absl/synchronization/mutex.h>
#include <utility>
#include "iresearch/common/stacktrace.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <absl/strings/str_cat.h>

#include <cstdio>
#include <execinfo.h>
#endif

namespace duckdb {

constexpr const idx_t Allocator::MAXIMUM_ALLOC_SIZE;

AllocatedData::AllocatedData() : allocator(nullptr), pointer(nullptr), allocated_size(0) {
}

AllocatedData::AllocatedData(Allocator &allocator, data_ptr_t pointer, idx_t allocated_size)
    : allocator(&allocator), pointer(pointer), allocated_size(allocated_size) {
	if (!pointer) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("AllocatedData object constructed with nullptr"));
	}
}
AllocatedData::~AllocatedData() {
	Reset();
}

AllocatedData::AllocatedData(AllocatedData &&other) noexcept
    : allocator(other.allocator), pointer(nullptr), allocated_size(0) {
	std::swap(pointer, other.pointer);
	std::swap(allocated_size, other.allocated_size);
}

AllocatedData &AllocatedData::operator=(AllocatedData &&other) noexcept {
	std::swap(allocator, other.allocator);
	std::swap(pointer, other.pointer);
	std::swap(allocated_size, other.allocated_size);
	return *this;
}

void AllocatedData::Reset() {
	if (!pointer) {
		return;
	}
	D_ASSERT(allocator);
	allocator->FreeData(pointer, allocated_size);
	allocated_size = 0;
	pointer = nullptr;
}

void AllocatedData::Reallocate(idx_t size) {
	D_ASSERT(allocator && pointer);
	pointer = allocator->ReallocateData(pointer, allocated_size, size);
	allocated_size = size;
}

//===--------------------------------------------------------------------===//
// Debug Info
//===--------------------------------------------------------------------===//
struct AllocatorDebugInfo {
#ifdef DEBUG
	~AllocatorDebugInfo();

	void AllocateData(data_ptr_t pointer, idx_t size);
	void FreeData(data_ptr_t pointer, idx_t size);
	void ReallocateData(data_ptr_t pointer, data_ptr_t new_pointer, idx_t old_size, idx_t new_size);

private:
	struct alignas(64) AllocationCount {
		std::atomic<int64_t> bytes {0};
	};
	static constexpr idx_t ALLOCATION_COUNT_SHARDS = 64;

	std::atomic<int64_t> &LocalAllocationCount();
	int64_t TotalAllocationCount() const;

	//! The number of bytes that are outstanding (i.e. that have been allocated - but not freed)
	//! Used for debug purposes
	std::array<AllocationCount, ALLOCATION_COUNT_SHARDS> allocation_count;
#ifdef DUCKDB_DEBUG_ALLOCATION
	absl::Mutex pointer_lock;
	//! Set of active outstanding pointers together with stack traces
	irs::containers::NodeHashMap<data_ptr_t, std::pair<idx_t, std::string>> pointers;
#endif
#endif
};

PrivateAllocatorData::PrivateAllocatorData() {
}

PrivateAllocatorData::~PrivateAllocatorData() {
}

//===--------------------------------------------------------------------===//
// Allocator
//===--------------------------------------------------------------------===//
Allocator::Allocator()
    : Allocator(Allocator::DefaultAllocate, Allocator::DefaultFree, Allocator::DefaultReallocate, nullptr) {
}

Allocator::Allocator(allocate_function_ptr_t allocate_function_p, free_function_ptr_t free_function_p,
                     reallocate_function_ptr_t reallocate_function_p, std::unique_ptr<PrivateAllocatorData> private_data_p)
    : allocate_function(allocate_function_p), free_function(free_function_p),
      reallocate_function(reallocate_function_p), private_data(std::move(private_data_p)) {
	D_ASSERT(allocate_function);
	D_ASSERT(free_function);
	D_ASSERT(reallocate_function);
#ifdef DEBUG
	if (!private_data) {
		private_data = std::make_unique<PrivateAllocatorData>();
	}
	private_data->debug_info = std::make_unique<AllocatorDebugInfo>();
#endif
}

Allocator::~Allocator() {
}

#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
static idx_t GetHugePageSize() {
	auto file = fopen("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size", "r");
	if (!file) {
		return 0;
	}
	int64_t huge_page_size = 0;
	char trailing;
	auto fields = fscanf(file, "%" SCNd64 " %c", &huge_page_size, &trailing);
	fclose(file);
	auto page_size = sysconf(_SC_PAGESIZE);
	if (fields != 1 || page_size <= 0 || huge_page_size < page_size || (huge_page_size & (huge_page_size - 1)) != 0 ||
	    huge_page_size % page_size != 0) {
		return 0;
	}
	return NumericCast<idx_t>(huge_page_size);
}
#endif

AllocatedData Allocator::TryAllocateHuge(idx_t size) {
	auto result = Allocate(size);
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
	static constexpr idx_t MIN_ADVISE_SIZE = 8ULL * 1024 * 1024;
	if (size >= MIN_ADVISE_SIZE) {
		static const idx_t huge_page_size = GetHugePageSize();
		if (huge_page_size != 0 && size / huge_page_size >= 4) {
			const auto base = reinterpret_cast<uintptr_t>(result.get());
			const auto offset = (huge_page_size - base % huge_page_size) % huge_page_size;
			const auto length = ((size - offset) / huge_page_size) * huge_page_size;
			// Only advise complete huge pages contained in this allocation.
			madvise(result.get() + offset, length, MADV_HUGEPAGE);
		}
	}
#endif
	return result;
}

data_ptr_t Allocator::AllocateData(idx_t size) {
	D_ASSERT(size > 0);
	if (size >= MAXIMUM_ALLOC_SIZE) {
		D_ASSERT(false);
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Requested allocation size of ", size,
		                        " is out of range - maximum allocation size is ", MAXIMUM_ALLOC_SIZE));
	}
	auto result = allocate_function(private_data.get(), size);
	if (!result) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
		                ERR_MSG("Failed to allocate block of ", size, " bytes (bad allocation)"),
		                ERR_HINT(OUT_OF_MEMORY_HINT));
	}
#ifdef DEBUG
	if (ShouldUseDebugInfo()) {
		private_data->debug_info->AllocateData(result, size);
	}
#endif
	return result;
}

void Allocator::FreeData(data_ptr_t pointer, idx_t size) {
	if (!pointer) {
		return;
	}
	D_ASSERT(size > 0);
#ifdef DEBUG
	if (ShouldUseDebugInfo()) {
		private_data->debug_info->FreeData(pointer, size);
	}
#endif
	free_function(private_data.get(), pointer, size);
}

data_ptr_t Allocator::ReallocateData(data_ptr_t pointer, idx_t old_size, idx_t size) {
	if (!pointer) {
		return nullptr;
	}
	if (size >= MAXIMUM_ALLOC_SIZE) {
		D_ASSERT(false);
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Requested re-allocation size of ", size,
		                        " is out of range - maximum allocation size is ", MAXIMUM_ALLOC_SIZE));
	}
	auto new_pointer = reallocate_function(private_data.get(), pointer, old_size, size);
	if (!new_pointer) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
		                ERR_MSG("Failed to re-allocate block of ", size, " bytes (bad allocation)"),
		                ERR_HINT(OUT_OF_MEMORY_HINT));
	}
#ifdef DEBUG
	if (ShouldUseDebugInfo()) {
		private_data->debug_info->ReallocateData(pointer, new_pointer, old_size, size);
	}
#endif
	return new_pointer;
}
std::shared_ptr<Allocator> &Allocator::DefaultAllocatorReference() {
	static std::shared_ptr<Allocator> DEFAULT_ALLOCATOR = std::make_shared<Allocator>();
	return DEFAULT_ALLOCATOR;
}

Allocator &Allocator::DefaultAllocator() {
	return *DefaultAllocatorReference();
}

void Allocator::MallocTrim(idx_t pad) {
#if defined(__GLIBC__) && !defined(DUCKDB_ENABLE_JEMALLOC)
	static constexpr int64_t TRIM_INTERVAL_MS = 100;
	static std::atomic<int64_t> LAST_TRIM_TICK_MS {-TRIM_INTERVAL_MS};

	int64_t last_trim_tick_ms = LAST_TRIM_TICK_MS.load();
	auto current_tick_ms = TimePoint::GetTickMs();

	if (current_tick_ms - last_trim_tick_ms < TRIM_INTERVAL_MS) {
		return; // We trimmed less than TRIM_INTERVAL_MS ago
	}
	if (!LAST_TRIM_TICK_MS.compare_exchange_strong(last_trim_tick_ms, current_tick_ms, std::memory_order_acquire,
	                                               std::memory_order_relaxed)) {
		return; // Another thread has updated LAST_TRIM_TICK_MS since we loaded it
	}

	// We successfully updated LAST_TRIM_TICK_MS, we can trim
	malloc_trim(pad);
#endif
}

//===--------------------------------------------------------------------===//
// Debug Info (extended)
//===--------------------------------------------------------------------===//
#ifdef DEBUG
AllocatorDebugInfo::~AllocatorDebugInfo() {
#ifdef DUCKDB_DEBUG_ALLOCATION
	if (TotalAllocationCount() != 0) {
		std::fputs("Outstanding allocations found for Allocator\n", stdout);
		for (auto &entry : pointers) {
			std::fputs(absl::StrCat("Allocation of size ", entry.second.first, " at address 0x",
			                        absl::Hex(reinterpret_cast<uintptr_t>(entry.first)), "\nStack trace:\n",
			                        entry.second.second, "\n\n")
			               .c_str(),
			           stdout);
		}
	}
#endif
	//! Verify that there is no outstanding memory still associated with the batched allocator
	//! Only works for access to the batched allocator through the batched allocator interface
	//! If this assertion triggers, enable DUCKDB_DEBUG_ALLOCATION for more information about the allocations
	D_ASSERT(TotalAllocationCount() == 0);
}

std::atomic<int64_t> &AllocatorDebugInfo::LocalAllocationCount() {
	return allocation_count[TaskScheduler::GetEstimatedCPUId() % ALLOCATION_COUNT_SHARDS].bytes;
}

int64_t AllocatorDebugInfo::TotalAllocationCount() const {
	int64_t total = 0;
	for (auto &count : allocation_count) {
		total += count.bytes.load(std::memory_order_relaxed);
	}
	return total;
}

void AllocatorDebugInfo::AllocateData(data_ptr_t pointer, idx_t size) {
	LocalAllocationCount().fetch_add(NumericCast<int64_t>(size), std::memory_order_relaxed);
#ifdef DUCKDB_DEBUG_ALLOCATION
	absl::MutexLock l(pointer_lock);
	pointers[pointer] = std::make_pair(size, StackTrace::GetStackTrace());
#endif
}

void AllocatorDebugInfo::FreeData(data_ptr_t pointer, idx_t size) {
	LocalAllocationCount().fetch_sub(NumericCast<int64_t>(size), std::memory_order_relaxed);
#ifdef DUCKDB_DEBUG_ALLOCATION
	absl::MutexLock l(pointer_lock);
	// verify that the pointer exists
	D_ASSERT(pointers.find(pointer) != pointers.end());
	// verify that the stored size matches the passed in size
	D_ASSERT(pointers[pointer].first == size);
	// erase the pointer
	pointers.erase(pointer);
#endif
}

void AllocatorDebugInfo::ReallocateData(data_ptr_t pointer, data_ptr_t new_pointer, idx_t old_size, idx_t new_size) {
	FreeData(pointer, old_size);
	AllocateData(new_pointer, new_size);
}

#endif

} // namespace duckdb
