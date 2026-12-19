#include "iresearch/common/allocator.hpp"

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/storage/block_allocator.hpp"

#include <cstdint>

#if defined(__linux__) && INTPTR_MAX == INT64_MAX
#include <cinttypes>
#include <cstdio>
#include <sys/mman.h>
#include <unistd.h>
#endif

#include <absl/cleanup/cleanup.h>

namespace duckdb {

AllocatedData::AllocatedData() : allocator(nullptr), pointer(nullptr), allocated_size(0) {
}

AllocatedData::AllocatedData(Allocator &allocator, data_ptr_t pointer, idx_t allocated_size)
    : allocator(&allocator), pointer(pointer), allocated_size(allocated_size) {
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
	D_ASSERT(allocator);
	allocator->FreeData(pointer, allocated_size);
	allocated_size = 0;
	pointer = nullptr;
}

void AllocatedData::Reallocate(Allocator &requester, idx_t size) {
	D_ASSERT(allocator && pointer && allocator->Budget() == requester.Budget());
	pointer = requester.ReallocateData(pointer, allocated_size, size);
	allocated_size = size;
}

//===--------------------------------------------------------------------===//
// Allocator
//===--------------------------------------------------------------------===//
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

static void CheckAllocationSize(idx_t size) {
	if (size >= Allocator::MAXIMUM_ALLOC_SIZE) {
		throw InternalException("Requested allocation size of %llu is out of range - maximum allocation size is %llu",
		                        size, Allocator::MAXIMUM_ALLOC_SIZE);
	}
}

data_ptr_t Allocator::AllocateData(idx_t size) {
	D_ASSERT(size > 0);
	CheckAllocationSize(size);
	if (!IsCounted()) {
		return BlockAllocator::AllocateUnpooled(size);
	}
	budget.Charge(size, requester);
	absl::Cleanup release = [&] {
		budget.Free(size);
	};
	const auto result = BlockAllocator::Get().AllocateData(size);
	std::move(release).Cancel();
	return result;
}

void Allocator::FreeData(data_ptr_t pointer, idx_t size) {
	if (!pointer) {
		return;
	}
	D_ASSERT(size > 0);
	if (!IsCounted()) {
		BlockAllocator::FreeUnpooled(pointer);
		return;
	}
	BlockAllocator::Get().FreeData(pointer, size);
	budget.Free(size);
}

data_ptr_t Allocator::ReallocateData(data_ptr_t pointer, idx_t old_size, idx_t size) {
	if (!pointer) {
		return nullptr;
	}
	CheckAllocationSize(size);
	if (!IsCounted()) {
		return BlockAllocator::ReallocateUnpooled(pointer, size);
	}
	const auto grown = size > old_size ? size - old_size : 0;
	if (grown != 0) {
		budget.Charge(grown, requester);
	}
	absl::Cleanup release = [&] {
		if (grown != 0) {
			budget.Free(grown);
		}
	};
	const auto result = BlockAllocator::Get().ReallocateData(pointer, old_size, size);
	std::move(release).Cancel();
	if (size < old_size) {
		budget.Free(old_size - size);
	}
	return result;
}

Allocator &Allocator::DefaultAllocator() {
	static Allocator allocator;
	return allocator;
}

} // namespace duckdb
