#include "iresearch/common/types/string_heap.hpp"

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/exception.hpp"
#include "utf8proc_wrapper.hpp"

#include <cstring>

namespace duckdb {

StringHeap::StringHeap(irs::TrackedAllocator<> allocator) : allocator(allocator) {
}

void StringHeap::Destroy() {
	allocator.Release();
}

void StringHeap::Move(StringHeap &other) {
	allocator = std::move(other.allocator);
}

idx_t StringHeap::SizeInBytes() const {
	return allocator.SizeInBytes();
}

idx_t StringHeap::AllocationSize() const {
	return allocator.AllocationSize();
}

} // namespace duckdb
