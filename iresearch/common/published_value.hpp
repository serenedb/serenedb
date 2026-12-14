//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/published_value.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/hazard_pointer.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/typedefs.hpp"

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
		delete current.load(std::memory_order_relaxed);
		for (auto node = retired.load(std::memory_order_relaxed); node;) {
			auto next = node->next;
			delete node;
			node = next;
		}
	}

	idx_t Version() const {
		return version.load(std::memory_order_relaxed);
	}

	template <class F>
	idx_t Read(F &&f) const {
		const auto observed = version.load(std::memory_order_acquire);
		HazardPointer hazard;
		const auto node = hazard.Protect(current);
		f(node ? &node->value : nullptr);
		return observed;
	}

	template <class REPLACES, class MAKE>
	bool Publish(REPLACES &&replaces, MAKE &&make) {
		HazardPointer hazard;
		Node *fresh = nullptr;
		auto node = hazard.Protect(current);
		while (true) {
			if (!replaces(node ? &node->value : nullptr)) {
				delete fresh;
				return false;
			}
			if (!fresh) {
				fresh = new Node {make(), nullptr};
			}
			if (current.compare_exchange_strong(node, fresh, std::memory_order_release, std::memory_order_relaxed)) {
				break;
			}
			node = hazard.Protect(current);
		}
		version.fetch_add(1, std::memory_order_release);
		if (node) {
			Retire(node);
		}
		return true;
	}

	void Clear() {
		const auto node = current.exchange(nullptr, std::memory_order_acquire);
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
		const HazardPointer::Held held;
		idx_t freed = 0;
		while (node) {
			const auto next = node->next;
			if (held.Contains(node)) {
				Push(node);
			} else {
				freed += Bytes(*node);
				HazardPointer::Reclaimed(node);
				delete node;
			}
			node = next;
		}
		retired_bytes.fetch_sub(freed, std::memory_order_relaxed);
	}

	atomic<idx_t> version {0};
	atomic<Node *> current {nullptr};
	atomic<Node *> retired {nullptr};
	atomic<idx_t> retired_bytes {0};
};

} // namespace duckdb
