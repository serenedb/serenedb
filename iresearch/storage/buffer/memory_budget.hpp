//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/memory_budget.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>

namespace duckdb {

struct SharedCounter {
	static constexpr idx_t kSlots = 64;
	static constexpr int64_t kBatch = 32 * 1024;

	static idx_t SlotIndex() noexcept;
	void Add(int64_t delta, idx_t slot) noexcept;
	idx_t Get(bool flush) const noexcept;

	struct alignas(64) Slot {
		std::atomic<int64_t> delta {0};
	};
	mutable std::atomic<int64_t> total {0};
	mutable std::array<Slot, kSlots> slots;
};

class SharedBudget {
public:
	static constexpr idx_t kUnlimited = std::numeric_limits<idx_t>::max();

	struct Failure {
		const SharedBudget *full;
		idx_t missing;

		explicit operator bool() const noexcept {
			return full != nullptr;
		}
	};

	explicit constexpr SharedBudget(idx_t limit = kUnlimited) noexcept : _limit(limit) {
	}
	SharedBudget(SharedBudget &parent, idx_t limit) noexcept : _parent(&parent), _limit(limit) {
	}

	[[nodiscard]] Failure TryCharge(idx_t bytes, idx_t slot = SharedCounter::SlotIndex()) noexcept;
	void Overdraw(idx_t bytes) noexcept;
	void Free(idx_t bytes, idx_t slot = SharedCounter::SlotIndex()) noexcept;

	idx_t Used() const noexcept {
		return _reserved.Get(true);
	}
	idx_t Estimate() const noexcept {
		return _reserved.Get(false);
	}
	idx_t Limit() const noexcept {
		return _limit.load();
	}
	[[nodiscard]] idx_t TrySetLimit(idx_t bytes) noexcept;

private:
	idx_t Take(idx_t bytes, idx_t slot) noexcept;
	void Release(idx_t bytes, idx_t slot, const SharedBudget *stop) noexcept;

	SharedBudget *_parent = nullptr;
	std::atomic<idx_t> _limit;
	SharedCounter _reserved;
};

} // namespace duckdb
