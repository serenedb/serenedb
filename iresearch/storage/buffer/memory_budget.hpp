//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/memory_budget.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/typedefs.hpp"

#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>
#include <utility>

namespace duckdb {

class DatabaseInstance;
class ClientContext;

class SharedBudget {
public:
	static constexpr idx_t kUnlimited = std::numeric_limits<idx_t>::max();

	using Reclaim = bool (*)(idx_t, const DatabaseInstance *, ClientContext *);

	constexpr SharedBudget() noexcept = default;
	explicit SharedBudget(Reclaim reclaim_p) noexcept : reclaim(reclaim_p) {
	}
	SharedBudget(SharedBudget &parent_p, idx_t limit_p) noexcept
	    : parent(&parent_p), limit(limit_p) {
	}

	SharedBudget(const SharedBudget &) = delete;
	SharedBudget &operator=(const SharedBudget &) = delete;

	void Charge(idx_t bytes, const DatabaseInstance *requester = nullptr, ClientContext *client = nullptr);
	idx_t TryCharge(idx_t bytes);
	void Overdraw(idx_t bytes) noexcept;
	void Free(idx_t bytes) noexcept;

	SharedBudget *Parent() const noexcept {
		return parent;
	}
	idx_t Used() const noexcept;
	idx_t Estimate() const noexcept {
		return reserved.load(std::memory_order_relaxed);
	}
	idx_t Limit() const noexcept {
		return limit.load();
	}
	void SetLimit(idx_t bytes) noexcept {
		limit.store(bytes);
	}

private:
	static constexpr idx_t kSlots = 64;
	static constexpr idx_t kBatch = 32 * 1024;

	static idx_t SlotIndex() noexcept;
	SharedBudget *ChargeParent(idx_t bytes, idx_t &missing) noexcept;
	idx_t Take(idx_t bytes, idx_t slot) noexcept;
	idx_t Reserve(idx_t bytes) noexcept;
	void Release(idx_t bytes, idx_t slot, const SharedBudget *stop) noexcept;
	void Return(idx_t bytes, idx_t slot) noexcept;
	void Settle() const noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(transfer_lock);
	[[noreturn]] void Exceeded(idx_t bytes) const;

	struct alignas(64) Slot {
		std::atomic<idx_t> spare {0};
	};

	SharedBudget *parent = nullptr;
	Reclaim reclaim = nullptr;
	std::atomic<idx_t> limit {kUnlimited};
	mutable absl::Mutex transfer_lock {absl::kConstInit};
	alignas(64) mutable std::atomic<idx_t> reserved {0};
	mutable std::array<Slot, kSlots> slots;
};

} // namespace duckdb
