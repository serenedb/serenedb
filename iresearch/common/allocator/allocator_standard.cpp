#include "iresearch/common/allocator.hpp"

#ifndef DUCKDB_ENABLE_JEMALLOC

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"

namespace duckdb {

optional_idx Allocator::DecayDelay() {
	return optional_idx();
}

bool Allocator::SupportsFlush() {
#if defined(__GLIBC__)
	return true;
#else
	return false;
#endif
}

void Allocator::ThreadFlush(bool allocator_background_threads, idx_t threshold, idx_t thread_count) {
	MallocTrim(thread_count * threshold);
}

void Allocator::ThreadIdle() {
	/* no-op */
}

void Allocator::FlushAll() {
	MallocTrim(0);
}

optional_idx Allocator::UnpurgedBytes() {
	return optional_idx();
}

void Allocator::SetBackgroundThreads(bool enable) {
	/* no-op */
}

} // namespace duckdb

#endif
