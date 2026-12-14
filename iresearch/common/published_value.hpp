//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/published_value.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/hazard_pointer.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/vector.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

namespace duckdb {

inline idx_t PublishedBytes(const string &value) {
	return value.capacity();
}

template <class T>
class PublishedValue {
public:
	PublishedValue() = default;
	PublishedValue(const PublishedValue &) = delete;
	PublishedValue &operator=(const PublishedValue &) = delete;
	~PublishedValue() {
		delete current.load(std::memory_order_acquire);
		for (auto node = retired.load(std::memory_order_acquire); node;) {
			auto next = node->next;
			delete node;
			node = next;
		}
	}

	idx_t Version() const {
		return version.load(std::memory_order_acquire);
	}

	template <class F>
	idx_t Read(F &&f) const {
		const auto observed = version.load(std::memory_order_acquire);
		auto &slot = HazardPointer::Slot();
		D_ASSERT(!slot.load(std::memory_order_relaxed));
		const auto node = Protect(slot, current.load(std::memory_order_acquire));
		absl::Cleanup release = [&] {
			HazardPointer::Released(node);
			slot.store(nullptr, std::memory_order_release);
		};
		f(node ? &node->value : nullptr);
		return observed;
	}

	template <class REPLACES, class MAKE>
	bool Publish(REPLACES &&replaces, MAKE &&make) {
		auto &slot = HazardPointer::Slot();
		D_ASSERT(!slot.load(std::memory_order_relaxed));
		absl::Cleanup release = [&] { slot.store(nullptr, std::memory_order_release); };
		Node *fresh = nullptr;
		auto node = Protect(slot, current.load(std::memory_order_acquire));
		while (true) {
			const bool replace = replaces(node ? &node->value : nullptr);
			HazardPointer::Released(node);
			if (!replace) {
				delete fresh;
				return false;
			}
			if (!fresh) {
				fresh = new Node {make(), nullptr};
			}
			if (current.compare_exchange_strong(node, fresh, std::memory_order_acq_rel, std::memory_order_acquire)) {
				break;
			}
			node = Protect(slot, node);
		}
		version.fetch_add(1, std::memory_order_release);
		if (node) {
			Retire(node);
		}
		return true;
	}

	void Clear() {
		const auto node = current.exchange(nullptr, std::memory_order_acq_rel);
		version.fetch_add(1, std::memory_order_release);
		if (node) {
			Retire(node);
		}
	}

private:
	static constexpr idx_t RECLAIM_BYTES = 64 * 1024;

	struct Node {
		T value;
		Node *next;
	};

	static idx_t Bytes(const Node &node) {
		return sizeof(Node) + PublishedBytes(node.value);
	}

	Node *Protect(atomic<const void *> &slot, Node *node) const {
		while (true) {
			slot.store(node, std::memory_order_relaxed);
			HazardPointer::ProtectFence();
			const auto again = current.load(std::memory_order_acquire);
			if (again == node) {
				return node;
			}
			node = again;
		}
	}

	void Push(Node *node) {
		node->next = retired.load(std::memory_order_relaxed);
		while (!retired.compare_exchange_weak(node->next, node, std::memory_order_release, std::memory_order_relaxed)) {
		}
	}

	void Retire(Node *node) {
		const auto bytes = Bytes(*node);
		Push(node);
		if (retired_bytes.fetch_add(bytes, std::memory_order_relaxed) + bytes >= RECLAIM_BYTES) {
			Reclaim();
		}
	}

	void Reclaim() {
		auto node = retired.exchange(nullptr, std::memory_order_acquire);
		idx_t taken = 0;
		for (auto it = node; it; it = it->next) {
			taken += Bytes(*it);
		}
		retired_bytes.fetch_sub(taken, std::memory_order_relaxed);
		const bool fenced = HazardPointer::ReclaimFence();
		vector<const void *> held;
		if (fenced) {
			HazardPointer::Collect(held);
		}
		idx_t kept = 0;
		while (node) {
			const auto next = node->next;
			if (!fenced || absl::c_binary_search(held, static_cast<const void *>(node))) {
				kept += Bytes(*node);
				Push(node);
			} else {
				HazardPointer::Reclaimed(node);
				delete node;
			}
			node = next;
		}
		retired_bytes.fetch_add(kept, std::memory_order_relaxed);
	}

	atomic<idx_t> version {0};
	atomic<Node *> current {nullptr};
	atomic<Node *> retired {nullptr};
	atomic<idx_t> retired_bytes {0};
};

} // namespace duckdb
