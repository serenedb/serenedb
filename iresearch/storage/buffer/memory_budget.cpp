#include "iresearch/storage/buffer/memory_budget.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

#include <algorithm>

namespace duckdb {

void SharedBudget::Charge(idx_t bytes, const DatabaseInstance *requester, ClientContext *client) {
	idx_t missing = 0;
	while (auto *full = ChargeParent(bytes, missing)) {
		if (!full->reclaim || bytes > full->Limit() || !full->reclaim(missing, requester, client)) [[unlikely]] {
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
			Release(bytes, slot, charged);
			return charged;
		}
	}
	return nullptr;
}

void SharedBudget::Overdraw(idx_t bytes) noexcept {
	for (auto *budget = this; budget; budget = budget->parent) {
		budget->reserved.fetch_add(bytes, std::memory_order_relaxed);
	}
}

void SharedBudget::Free(idx_t bytes) noexcept {
	Release(bytes, SlotIndex(), nullptr);
}

void SharedBudget::Release(idx_t bytes, idx_t slot, const SharedBudget *stop) noexcept {
	for (auto *budget = this; budget != stop; budget = budget->parent) {
		budget->Return(bytes, slot);
	}
}

idx_t SharedBudget::Used() const noexcept {
	const absl::MutexLock guard(transfer_lock);
	Settle();
	return reserved.load();
}

idx_t SharedBudget::SlotIndex() noexcept {
	return TaskScheduler::GetEstimatedCPUId() % kSlots;
}

idx_t SharedBudget::Take(idx_t bytes, idx_t slot) noexcept {
	const bool small = bytes && bytes < kBatch;
	if (small) {
		auto &spare = slots[slot].spare;
		auto available = spare.load(std::memory_order_relaxed);
		SDB_PARK_ONCE_ON_FAILURE("budget_before_small_charge");
		while (available >= bytes) {
			if (spare.compare_exchange_weak(available, available - bytes, std::memory_order_relaxed)) {
				if (Estimate() <= Limit()) {
					return 0;
				}
				reserved.fetch_sub(bytes, std::memory_order_relaxed);
				break;
			}
		}
	} else if (Reserve(bytes) == 0) {
		return 0;
	}
	const absl::MutexLock guard(transfer_lock);
	if (small) {
		if (Reserve(kBatch) == 0) {
			Return(kBatch - bytes, slot);
			return 0;
		}
		if (Reserve(bytes) == 0) {
			return 0;
		}
	}
	Settle();
	return Reserve(bytes);
}

idx_t SharedBudget::Reserve(idx_t bytes) noexcept {
	auto current = reserved.load(std::memory_order_relaxed);
	while (true) {
		const auto maximum = Limit();
		if (current > maximum) {
			const auto excess = current - maximum;
			return excess + std::min(bytes, kUnlimited - excess);
		}
		if (bytes > maximum - current) {
			return bytes - (maximum - current);
		}
		const auto next = current + bytes;
		if (reserved.compare_exchange_weak(current, next)) {
			const auto latest = Limit();
			if (next <= latest) {
				return 0;
			}
			reserved.fetch_sub(bytes, std::memory_order_relaxed);
			return next - latest;
		}
	}
}

void SharedBudget::Return(idx_t bytes, idx_t slot) noexcept {
	if (bytes < kBatch) {
		auto &spare = slots[slot].spare;
		auto available = spare.load(std::memory_order_relaxed);
		while (available <= kBatch - bytes) {
			if (spare.compare_exchange_weak(available, available + bytes, std::memory_order_relaxed)) {
				return;
			}
		}
	}
	reserved.fetch_sub(bytes, std::memory_order_relaxed);
}

void SharedBudget::Settle() const noexcept {
	idx_t spare = 0;
	for (auto &slot : slots) {
		if (slot.spare.load(std::memory_order_relaxed)) {
			spare += slot.spare.exchange(0, std::memory_order_relaxed);
		}
	}
	if (spare) {
		reserved.fetch_sub(spare);
	}
}

void SharedBudget::Exceeded(idx_t bytes) const {
	throw OutOfMemoryException("failed to allocate data of size %s (%s/%s used)",
	                           StringUtil::BytesToHumanReadableString(bytes),
	                           StringUtil::BytesToHumanReadableString(Used()),
	                           StringUtil::BytesToHumanReadableString(Limit()));
}

} // namespace duckdb
