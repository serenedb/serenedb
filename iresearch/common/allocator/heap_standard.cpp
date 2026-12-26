////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/heap.hpp"

#if defined(__GLIBC__)
#include "iresearch/common/time_point.hpp"

#include <atomic>
#include <malloc.h>
#endif

namespace duckdb {
namespace {

void MallocTrim(idx_t pad) {
#if defined(__GLIBC__)
	static constexpr int64_t TRIM_INTERVAL_MS = 100;
	static std::atomic<int64_t> LAST_TRIM_TICK_MS {-TRIM_INTERVAL_MS};

	auto last_trim_tick_ms = LAST_TRIM_TICK_MS.load();
	const auto current_tick_ms = TimePoint::GetTickMs();
	if (current_tick_ms - last_trim_tick_ms >= TRIM_INTERVAL_MS &&
	    LAST_TRIM_TICK_MS.compare_exchange_strong(last_trim_tick_ms, current_tick_ms, std::memory_order_acquire,
	                                              std::memory_order_relaxed)) {
		malloc_trim(pad);
	}
#endif
}

}

optional_idx Heap::DecayDelay() {
	return optional_idx();
}

bool Heap::SupportsFlush() {
#if defined(__GLIBC__)
	return true;
#else
	return false;
#endif
}

void Heap::ThreadFlush(bool, idx_t threshold, idx_t thread_count) {
	MallocTrim(thread_count * threshold);
}

void Heap::ThreadIdle() {
}

void Heap::FlushAll() {
	MallocTrim(0);
}

optional_idx Heap::UnpurgedBytes() {
	return optional_idx();
}

void Heap::SetBackgroundThreads(bool) {
}

} // namespace duckdb
