#include "iresearch/common/hazard_pointer.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>
#include <linux/membarrier.h>
#include <sys/syscall.h>
#include <unistd.h>

namespace duckdb {

namespace {

struct ABSL_CACHELINE_ALIGNED HazardSlot {
	atomic<const void *> pointer {nullptr};
	atomic<bool> taken {false};
};

struct SlotBlock {
	HazardSlot slots[64];
	SlotBlock *next = nullptr;
};

atomic<SlotBlock *> blocks {nullptr};

bool RegisterMembarrier() {
#ifdef DUCKDB_HAZARD_TSAN
	return false;
#else
	return syscall(__NR_membarrier, MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED, 0, 0) == 0;
#endif
}

const bool membarrier_expedited = RegisterMembarrier();

HazardSlot &AcquireSlot() {
	for (auto block = blocks.load(std::memory_order_acquire); block; block = block->next) {
		for (auto &slot : block->slots) {
			if (!slot.taken.load(std::memory_order_relaxed) && !slot.taken.exchange(true, std::memory_order_acquire)) {
				return slot;
			}
		}
	}
	auto block = new SlotBlock();
	block->slots[0].taken.store(true, std::memory_order_relaxed);
	block->next = blocks.load(std::memory_order_relaxed);
	while (!blocks.compare_exchange_weak(block->next, block, std::memory_order_release, std::memory_order_relaxed)) {
	}
	return block->slots[0];
}

struct ThreadSlot {
	HazardSlot *slot = nullptr;

	~ThreadSlot() {
		if (slot) {
			slot->taken.store(false, std::memory_order_release);
		}
	}
};

thread_local ThreadSlot thread_slot;

} // namespace

atomic<const void *> &HazardPointer::Slot() {
	if (!thread_slot.slot) {
		thread_slot.slot = &AcquireSlot();
	}
	return thread_slot.slot->pointer;
}

void HazardPointer::ProtectFence() {
	if (membarrier_expedited) {
		std::atomic_signal_fence(std::memory_order_seq_cst);
	} else {
		std::atomic_thread_fence(std::memory_order_seq_cst);
	}
}

bool HazardPointer::ReclaimFence() {
	if (!membarrier_expedited) {
		std::atomic_thread_fence(std::memory_order_seq_cst);
		return true;
	}
	return syscall(__NR_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0, 0) == 0;
}

HazardPointer::Held::Held() {
	if (!ReclaimFence()) {
		all = true;
		return;
	}
	for (auto block = blocks.load(std::memory_order_acquire); block; block = block->next) {
		for (const auto &slot : block->slots) {
			if (const auto pointer = slot.pointer.load(std::memory_order_acquire)) {
				pointers.push_back(pointer);
			}
		}
	}
	absl::c_sort(pointers, std::less<>());
}

} // namespace duckdb
