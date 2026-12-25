////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/assert.hpp"

#include <absl/algorithm/container.h>

#include <atomic>
#include <functional>
#include <vector>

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
	T *Protect(const std::atomic<T *> &source) {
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
		std::vector<const void *> pointers;
	};

	template <class T>
	static void Reclaimed(const T *pointer) {
#ifdef DUCKDB_HAZARD_TSAN
		__tsan_acquire(const_cast<T *>(pointer));
#endif
	}

private:
	static std::atomic<const void *> &Slot();
	static void ProtectFence();
	static bool ReclaimFence();

	void Released() const {
#ifdef DUCKDB_HAZARD_TSAN
		__tsan_release(const_cast<void *>(held));
#endif
	}

	std::atomic<const void *> &slot;
	const void *held = nullptr;
};

} // namespace duckdb
