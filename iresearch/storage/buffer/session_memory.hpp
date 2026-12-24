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

#include <atomic>
#include <memory>
#include <vector>

namespace duckdb {

struct EvictionQueue;

struct SessionMemory {
	explicit SessionMemory(SharedBudget &root);
	~SessionMemory();
	SessionMemory(const SessionMemory &) = delete;
	SessionMemory &operator=(const SessionMemory &) = delete;

	bool IsIdle() const noexcept {
		return blocks.load() == 0 && budget.Used() == 0;
	}

	SharedBudget budget;
	Allocator allocator {&budget};
	std::vector<std::unique_ptr<EvictionQueue>> queues;
	EvictionProgress progress;
	std::atomic<idx_t> blocks {0};
	TemporaryMemoryLevel temporary;
};

class SessionMemoryLimit {
public:
	SessionMemoryLimit() noexcept = default;
	~SessionMemoryLimit();
	SessionMemoryLimit(const SessionMemoryLimit &) = delete;
	SessionMemoryLimit &operator=(const SessionMemoryLimit &) = delete;

	void Set(idx_t limit);
	SessionMemory *Memory() const noexcept {
		auto *memory = _memory.load(std::memory_order_acquire);
		return memory && memory->budget.Limit() != SharedBudget::kUnlimited ? memory : nullptr;
	}

private:
	std::atomic<SessionMemory *> _memory {nullptr};
};

} // namespace duckdb
