//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/session_memory.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/allocator.hpp"
#include "iresearch/storage/buffer/eviction_progress.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"

#include <memory>
#include <vector>

namespace duckdb {

struct EvictionQueue;

struct SessionMemory {
	explicit SessionMemory(SharedBudget &root);
	~SessionMemory();
	SessionMemory(const SessionMemory &) = delete;
	SessionMemory &operator=(const SessionMemory &) = delete;

	SharedBudget budget;
	Allocator allocator {&budget};
	std::vector<std::unique_ptr<EvictionQueue>> queues;
	EvictionProgress progress;
	TemporaryMemoryLevel temporary {budget};
};

struct SessionMemoryCloser {
	void operator()(SessionMemory *session) const;
};
using SessionMemoryHandle = std::unique_ptr<SessionMemory, SessionMemoryCloser>;

} // namespace duckdb
