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

#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <limits>
#include <utility>

namespace duckdb {

class DatabaseInstance;

class SharedBudget {
public:
	static constexpr idx_t kUnlimited = std::numeric_limits<idx_t>::max();

	constexpr SharedBudget() noexcept = default;
	SharedBudget(SharedBudget &parent_p, idx_t limit_p) noexcept
	    : parent(&parent_p), limit(limit_p) {
	}

	SharedBudget(const SharedBudget &) = delete;
	SharedBudget &operator=(const SharedBudget &) = delete;

	void Charge(idx_t bytes, const DatabaseInstance *requester = nullptr);
	idx_t TryCharge(idx_t bytes);
	void Overdraw(idx_t bytes) noexcept;
	void Free(idx_t bytes) noexcept;

	SharedBudget *Parent() const noexcept {
		return parent;
	}
	idx_t Used() const noexcept;
	idx_t Estimate() const noexcept;
	idx_t Limit() const noexcept {
		return limit.load(std::memory_order_relaxed);
	}
	void SetLimit(idx_t limit_p) noexcept {
		limit.store(limit_p, std::memory_order_relaxed);
	}

private:
	static constexpr idx_t kSlots = 64;
	static constexpr int64_t kSlotFlush = int64_t(32) << 10;
	static constexpr idx_t kSlack = kSlots * static_cast<idx_t>(kSlotFlush);

	static idx_t SlotIndex() noexcept;

	SharedBudget *ChargeParent(idx_t bytes, idx_t &missing) noexcept;
	idx_t Take(idx_t bytes, idx_t slot) noexcept;
	bool TryTake(idx_t bytes, idx_t slack) noexcept;
	bool Reclaim(idx_t bytes, const DatabaseInstance *requester);
	void Cache(int64_t delta, idx_t slot) noexcept;
	void Settle() noexcept;
	[[noreturn]] void Exceeded(idx_t bytes) const;

	static bool Fits(idx_t bytes, idx_t used, idx_t limit) noexcept {
		return bytes <= limit && used <= limit - bytes;
	}

	struct alignas(64) Slot {
		std::atomic<int64_t> bytes {0};
	};

	SharedBudget *parent = nullptr;
	std::atomic<idx_t> limit {kUnlimited};
	alignas(64) std::atomic<idx_t> used {0};
	std::array<Slot, kSlots> slots;
};

inline constinit SharedBudget gUnlimitedBudget;

class LocalBudget {
public:
	explicit LocalBudget(SharedBudget &parent_p) noexcept : parent(&parent_p) {
	}
	~LocalBudget();

	LocalBudget(LocalBudget &&other) noexcept
	    : parent(other.parent), held(std::exchange(other.held, 0)), used(std::exchange(other.used, 0)) {
	}
	LocalBudget &operator=(LocalBudget &&other) noexcept;

	void Charge(idx_t bytes) {
		if (bytes > Available()) [[unlikely]] {
			Grow(bytes - Available());
		}
		used += bytes;
	}
	void Free(idx_t bytes) noexcept {
		D_ASSERT(bytes <= used);
		used -= bytes;
		if (Available() > kMaxSpare) [[unlikely]] {
			Trim();
		}
	}
	void Trim() noexcept;

	SharedBudget &Parent() const noexcept {
		return *parent;
	}

private:
	static constexpr idx_t kMaxReserveStep = idx_t(1) << 20;
	static constexpr idx_t kMaxSpare = 2 * kMaxReserveStep;

	idx_t Available() const noexcept {
		return held - used;
	}
	void Grow(idx_t shortfall);
	void Take(idx_t bytes);

	SharedBudget *parent;
	idx_t held = 0;
	idx_t used = 0;
};

class BudgetRef {
public:
	BudgetRef(LocalBudget &budget) noexcept // NOLINT: implicit conversion
	    : bits(std::bit_cast<uintptr_t>(&budget)) {
	}
	BudgetRef(SharedBudget &budget) noexcept // NOLINT: implicit conversion
	    : bits(std::bit_cast<uintptr_t>(&budget) | kShared) {
	}

	void Charge(idx_t bytes, const DatabaseInstance *requester = nullptr) const {
		if (IsLocal()) {
			Local().Charge(bytes);
		} else {
			Account().Charge(bytes, requester);
		}
	}
	void Free(idx_t bytes) const noexcept {
		if (IsLocal()) {
			Local().Free(bytes);
		} else {
			Account().Free(bytes);
		}
	}

	SharedBudget &Account() const noexcept {
		return IsLocal() ? Local().Parent() : *std::bit_cast<SharedBudget *>(bits & ~kShared);
	}

	void *Opaque() const noexcept {
		return std::bit_cast<void *>(bits);
	}
	static BudgetRef FromOpaque(void *opaque) noexcept {
		return BudgetRef(std::bit_cast<uintptr_t>(opaque));
	}

	friend bool operator==(BudgetRef, BudgetRef) noexcept = default;

private:
	static constexpr uintptr_t kShared = 1;
	static_assert(alignof(LocalBudget) > kShared);
	static_assert(alignof(SharedBudget) > kShared);

	explicit BudgetRef(uintptr_t bits_p) noexcept : bits(bits_p) {
	}

	bool IsLocal() const noexcept {
		return (bits & kShared) == 0;
	}
	LocalBudget &Local() const noexcept {
		return *std::bit_cast<LocalBudget *>(bits);
	}

	uintptr_t bits;
};

} // namespace duckdb
