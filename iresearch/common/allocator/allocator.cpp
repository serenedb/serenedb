#include "iresearch/common/allocator.hpp"

#include "iresearch/common/array.hpp"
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

namespace duckdb {

AllocatedData::AllocatedData() : pointer(nullptr), allocated_size(0) {
}

AllocatedData::AllocatedData(irs::TrackedAllocator<> allocator, idx_t size)
    : AllocatedData(allocator, allocator.AllocateData(size), size) {
}

AllocatedData::AllocatedData(irs::TrackedAllocator<> allocator, data_ptr_t pointer, idx_t allocated_size)
    : allocator(allocator), pointer(pointer), allocated_size(allocated_size) {
	if (!pointer) {
		throw InternalException("AllocatedData object constructed with nullptr");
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
	if (allocator) {
		allocator->FreeData(pointer, allocated_size);
	}
	allocated_size = 0;
	pointer = nullptr;
}

void AllocatedData::Reallocate(idx_t size) {
	D_ASSERT(allocator && pointer);
	pointer = allocator->ReallocateData(pointer, allocated_size, size);
	allocated_size = size;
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

AllocatedData AllocatedData::TryAllocateHuge(irs::TrackedAllocator<> allocator, idx_t size) {
	AllocatedData result(allocator, size);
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

void Allocator::MallocTrim(idx_t pad) {
#if defined(__GLIBC__) && !defined(DUCKDB_ENABLE_JEMALLOC)
	static constexpr int64_t TRIM_INTERVAL_MS = 100;
	static atomic<int64_t> LAST_TRIM_TICK_MS {-TRIM_INTERVAL_MS};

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

} // namespace duckdb
