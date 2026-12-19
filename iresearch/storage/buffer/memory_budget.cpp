#include "iresearch/storage/buffer/memory_budget.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>

namespace duckdb {

static idx_t Clamped(idx_t used) noexcept {
	return static_cast<int64_t>(used) < 0 ? 0 : used;
}

void SharedBudget::Charge(idx_t bytes, const DatabaseInstance *requester) {
	idx_t missing = 0;
	while (auto *full = ChargeParent(bytes, missing)) {
		if (bytes > full->Limit() || !full->Reclaim(missing, requester)) [[unlikely]] {
			full->Exceeded(bytes);
		}
	}
}

idx_t SharedBudget::TryCharge(idx_t bytes) {
	idx_t missing = 0;
	return ChargeParent(bytes, missing) ? missing : 0;
}

SharedBudget *SharedBudget::ChargeParent(idx_t bytes, idx_t &missing) noexcept {
	const auto slot = SlotIndex();
	for (auto *charged = this; charged; charged = charged->parent) {
		missing = charged->Take(bytes, slot);
		if (missing != 0) [[unlikely]] {
			for (auto *budget = this; budget != charged; budget = budget->parent) {
				budget->Cache(-static_cast<int64_t>(bytes), slot);
			}
			return charged;
		}
	}
	return nullptr;
}

void SharedBudget::Overdraw(idx_t bytes) noexcept {
	const auto slot = SlotIndex();
	for (auto *budget = this; budget; budget = budget->parent) {
		budget->Cache(static_cast<int64_t>(bytes), slot);
	}
}

void SharedBudget::Free(idx_t bytes) noexcept {
	const auto slot = SlotIndex();
	for (auto *budget = this; budget; budget = budget->parent) {
		budget->Cache(-static_cast<int64_t>(bytes), slot);
	}
}

idx_t SharedBudget::Used() const noexcept {
	auto result = used.load(std::memory_order_relaxed);
	for (const auto &slot : slots) {
		result += static_cast<idx_t>(slot.bytes.load(std::memory_order_relaxed));
	}
	return Clamped(result);
}

idx_t SharedBudget::Estimate() const noexcept {
	return Clamped(used.load(std::memory_order_relaxed));
}

idx_t SharedBudget::SlotIndex() noexcept {
	return TaskScheduler::GetEstimatedCPUId() % kSlots;
}

idx_t SharedBudget::Take(idx_t bytes, idx_t slot) noexcept {
	const auto current_limit = Limit();
	if (current_limit == kUnlimited ||
	    (bytes < static_cast<idx_t>(kSlotFlush) && Fits(bytes, Estimate() + kSlack, current_limit))) {
		Cache(static_cast<int64_t>(bytes), slot);
		return 0;
	}
	if (TryTake(bytes, kSlack)) {
		return 0;
	}
	Settle();
	if (TryTake(bytes, 0)) {
		return 0;
	}
	const auto needed = Estimate() + bytes;
	return needed > current_limit ? needed - current_limit : 1;
}

bool SharedBudget::TryTake(idx_t bytes, idx_t slack) noexcept {
	auto current = used.load(std::memory_order_relaxed);
	while (Fits(bytes, Clamped(current) + slack, Limit())) {
		if (used.compare_exchange_weak(current, current + bytes, std::memory_order_relaxed)) {
			return true;
		}
	}
	return false;
}

bool SharedBudget::Reclaim(idx_t bytes, const DatabaseInstance *requester) {
	auto &pool = BufferPool::Get();
	return this == &pool.Root() && pool.ReclaimMemory(bytes, requester);
}

void SharedBudget::Cache(int64_t delta, idx_t slot) noexcept {
	if (delta >= kSlotFlush || delta <= -kSlotFlush) {
		used.fetch_add(static_cast<idx_t>(delta), std::memory_order_relaxed);
		return;
	}
	auto &cache = slots[slot].bytes;
	const auto cached = cache.fetch_add(delta, std::memory_order_relaxed) + delta;
	if (cached >= kSlotFlush || cached <= -kSlotFlush) {
		used.fetch_add(static_cast<idx_t>(cache.exchange(0, std::memory_order_relaxed)), std::memory_order_relaxed);
	}
}

void SharedBudget::Settle() noexcept {
	for (auto &slot : slots) {
		if (slot.bytes.load(std::memory_order_relaxed) != 0) {
			used.fetch_add(static_cast<idx_t>(slot.bytes.exchange(0, std::memory_order_relaxed)),
			               std::memory_order_relaxed);
		}
	}
}

void SharedBudget::Exceeded(idx_t bytes) const {
	throw OutOfMemoryException("failed to allocate data of size %s (%s/%s used)",
	                           StringUtil::BytesToHumanReadableString(bytes),
	                           StringUtil::BytesToHumanReadableString(Used()),
	                           StringUtil::BytesToHumanReadableString(Limit()));
}

LocalBudget::~LocalBudget() {
	D_ASSERT(used == 0);
	if (held != 0) {
		parent->Free(held);
	}
}

LocalBudget &LocalBudget::operator=(LocalBudget &&other) noexcept {
	if (this != &other) {
		D_ASSERT(used == 0);
		if (held != 0) {
			parent->Free(held);
		}
		parent = other.parent;
		held = std::exchange(other.held, 0);
		used = std::exchange(other.used, 0);
	}
	return *this;
}

void LocalBudget::Grow(idx_t shortfall) {
	if (const auto step = std::min(held, kMaxReserveStep); step > shortfall) {
		try {
			Take(step);
			return;
		} catch (const OutOfMemoryException &) {
		}
	}
	Take(shortfall);
}

void LocalBudget::Take(idx_t bytes) {
	parent->Charge(bytes);
	held += bytes;
}

void LocalBudget::Trim() noexcept {
	if (const auto spare = Available(); spare != 0) {
		parent->Free(spare);
		held = used;
	}
}

} // namespace duckdb
