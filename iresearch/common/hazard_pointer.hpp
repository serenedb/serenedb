//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/hazard_pointer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/vector.hpp"

#if defined(__SANITIZE_THREAD__) || (defined(__has_feature) && __has_feature(thread_sanitizer))
extern "C" void __tsan_acquire(void *addr);
extern "C" void __tsan_release(void *addr);
#define DUCKDB_HAZARD_TSAN 1
#endif

namespace duckdb {

class HazardPointer {
public:
	static atomic<const void *> &Slot();
	static void ProtectFence();
	static bool ReclaimFence();
	static void Collect(vector<const void *> &held);

	static void Released(const void *pointer) {
#ifdef DUCKDB_HAZARD_TSAN
		__tsan_release(const_cast<void *>(pointer));
#endif
	}
	static void Reclaimed(const void *pointer) {
#ifdef DUCKDB_HAZARD_TSAN
		__tsan_acquire(const_cast<void *>(pointer));
#endif
	}
};

} // namespace duckdb
