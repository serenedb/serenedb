//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/hazard_pointer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/vector.hpp"

#include <absl/algorithm/container.h>

#include <functional>

#if defined(__SANITIZE_THREAD__) || (defined(__has_feature) && __has_feature(thread_sanitizer))
extern "C" void __tsan_acquire(void *addr);
extern "C" void __tsan_release(void *addr);
#define DUCKDB_HAZARD_TSAN 1
#endif

namespace duckdb {

class HazardPointer {
public:
	HazardPointer() : slot(Slot()) {
		D_ASSERT(!slot.load(std::memory_order_relaxed));
	}
	HazardPointer(const HazardPointer &) = delete;
	HazardPointer &operator=(const HazardPointer &) = delete;
	~HazardPointer() {
		Released();
		slot.store(nullptr, std::memory_order_release);
	}

	template <class T>
	T *Protect(const atomic<T *> &source) {
		Released();
		auto pointer = source.load(std::memory_order_relaxed);
		while (true) {
			slot.store(pointer, std::memory_order_relaxed);
			ProtectFence();
			const auto again = source.load(std::memory_order_acquire);
			if (again == pointer) {
				held = pointer;
				return pointer;
			}
			pointer = again;
		}
	}

	class Held {
	public:
		Held();

		template <class T>
		bool Contains(const T *pointer) const {
			return all || absl::c_binary_search(pointers, static_cast<const void *>(pointer), std::less<>());
		}

	private:
		bool all = false;
		vector<const void *> pointers;
	};

	template <class T>
	static void Reclaimed(const T *pointer) {
#ifdef DUCKDB_HAZARD_TSAN
		__tsan_acquire(const_cast<T *>(pointer));
#endif
	}

private:
	static atomic<const void *> &Slot();
	static void ProtectFence();
	static bool ReclaimFence();

	void Released() const {
#ifdef DUCKDB_HAZARD_TSAN
		__tsan_release(const_cast<void *>(held));
#endif
	}

	atomic<const void *> &slot;
	const void *held = nullptr;
};

} // namespace duckdb
