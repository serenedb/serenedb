//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/heap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

struct Heap {
	static bool SupportsFlush();
	static optional_idx DecayDelay();
	static void ThreadFlush(bool allocator_background_threads, idx_t threshold, idx_t thread_count);
	static void ThreadIdle();
	static void FlushAll();
	static optional_idx UnpurgedBytes();
	static void SetBackgroundThreads(bool enable);
};

}
