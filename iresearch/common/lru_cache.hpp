//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/lru_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <functional>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/exception.hpp"
#include <list>
#include <absl/synchronization/mutex.h>
#include <memory>
#include <string>
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

struct DefaultPayload {
	idx_t GetWeight() const {
		return 1;
	}
};

// A LRU cache implementation, whose value could be accessed in a shared manner with shared pointer.
// Notice, it's not thread-safe.
template <typename Key, typename Val, typename Payload = DefaultPayload,
          typename KeyHash = absl::container_internal::hash_default_hash<Key>,
          typename KeyEqual = absl::container_internal::hash_default_eq<Key>>
class SharedLruCache {
public:
	using key_type = Key;
	using mapped_type = std::shared_ptr<Val>;
	using hasher = KeyHash;
	using key_equal = KeyEqual;

	// @param max_total_weight_p: Maximum total weight (in relevant unit) of entries. 0 means unlimited.
	explicit SharedLruCache(idx_t max_total_weight_p) : max_total_weight(max_total_weight_p), current_total_weight(0) {
	}

	// Disable copy and move
	SharedLruCache(const SharedLruCache &) = delete;
	SharedLruCache &operator=(const SharedLruCache &) = delete;

	~SharedLruCache() = default;

	// Insert `value` with key `key` and explicit memory size. This will replace any previous entry with the same key.
	template <typename... Types>
	void Put(Key key, std::shared_ptr<Val> value, Types... constructor_args) {
		// Remove existing entry if present
		auto existing_it = entry_map.find(key);
		if (existing_it != entry_map.end()) {
			DeleteImpl(existing_it);
		}

		auto payload = std::make_unique<Payload>(std::forward<Types>(constructor_args)...);
		auto payload_weight = payload->GetWeight();

		// Evict entries if needed to make room
		if (max_total_weight > 0 && payload_weight > 0) {
			EvictIfNeeded(payload_weight);
		}

		// Add new entry
		lru_list.emplace_front(std::move(key));
		Entry new_entry;
		new_entry.value = std::move(value);
		new_entry.lru_iterator = lru_list.begin();
		new_entry.payload = std::move(payload);
		new_entry.payload_weight = payload_weight;

		entry_map.emplace(std::cref(lru_list.front()), std::move(new_entry));
		StoreRacy(current_total_weight, current_total_weight + payload_weight);
	}

	// Delete the entry with key `key`.
	// Return whether the requested `key` is found in the cache.
	template <typename K>
	bool Delete(const K &key) {
		auto it = entry_map.find(key);
		if (it == entry_map.end()) {
			return false;
		}
		DeleteImpl(it);
		return true;
	}

	template <typename Owner>
	void DeleteOwnedBy(const Owner *owner) {
		for (auto key = lru_list.begin(); key != lru_list.end();) {
			const auto it = entry_map.find(*key++);
			if (it->second.payload->owner == owner) {
				DeleteImpl(it);
			}
		}
	}

	// Look up the entry with key `key`. Return nullptr if not found.
	template <typename K>
	std::shared_ptr<Val> Get(const K &key) {
		auto entry_map_iter = entry_map.find(key);
		if (entry_map_iter == entry_map.end()) {
			return nullptr;
		}

		// Move to front, which indicates most recently used.
		lru_list.splice(lru_list.begin(), lru_list, entry_map_iter->second.lru_iterator);
		return entry_map_iter->second.value;
	}

	// Clear the whole cache.
	void Clear() {
		entry_map.clear();
		lru_list.clear();
		StoreRacy(current_total_weight, idx_t(0));
	}

	// Evict entries based on their access, until we've freed at least the target number of bytes or there's no entries
	// in the cache. Return number of bytes freed.
	idx_t EvictToReduceAtLeast(idx_t target_weight) {
		idx_t freed = 0;
		while (!lru_list.empty() && freed < target_weight) {
			const auto &stale_key = lru_list.back();
			auto stale_it = entry_map.find(stale_key);
			D_ASSERT(stale_it != entry_map.end());
			freed += stale_it->second.payload_weight;
			DeleteImpl(stale_it);
		}
		return freed;
	}

	void SetCapacity(idx_t new_max_total_weight) {
		StoreRacy(max_total_weight, new_max_total_weight);
		EvictIfNeeded(0);
	}

	idx_t Capacity() const {
		return max_total_weight;
	}
	idx_t CurrentTotalWeight() const {
		return current_total_weight;
	}
	idx_t CapacityRacy() const {
		return LoadRacy(max_total_weight);
	}
	idx_t CurrentTotalWeightRacy() const {
		return LoadRacy(current_total_weight);
	}
	size_t Size() const {
		return entry_map.size();
	}
	bool IsEmpty() const {
		return entry_map.empty();
	}

private:
	struct Entry {
		std::shared_ptr<Val> value;
		idx_t memory;
		typename std::list<Key>::iterator lru_iterator;
		// Record payload weight, which is used for global weight control.
		std::unique_ptr<Payload> payload;
		idx_t payload_weight;
	};

	using KeyConstReference = std::reference_wrapper<const Key>;

	struct KeyReferenceHash {
		using is_transparent = void;

		size_t operator()(KeyConstReference key) const {
			return KeyHash()(key.get());
		}
		template <typename K>
		size_t operator()(const K &key) const {
			return KeyHash()(key);
		}
	};

	struct KeyReferenceEqual {
		using is_transparent = void;

		bool operator()(KeyConstReference lhs, KeyConstReference rhs) const {
			return KeyEqual()(lhs.get(), rhs.get());
		}
		template <typename K>
		bool operator()(KeyConstReference lhs, const K &rhs) const {
			return KeyEqual()(lhs.get(), rhs);
		}
		template <typename K>
		bool operator()(const K &lhs, KeyConstReference rhs) const {
			return KeyEqual()(lhs, rhs.get());
		}
	};

	using EntryMap = irs::containers::NodeHashMap<KeyConstReference, Entry, KeyReferenceHash, KeyReferenceEqual>;

	void DeleteImpl(typename EntryMap::iterator iter) {
		auto lru_iterator = iter->second.lru_iterator;
		StoreRacy(current_total_weight, current_total_weight - iter->second.payload_weight);
		entry_map.erase(iter);
		lru_list.erase(lru_iterator);
	}

	void EvictIfNeeded(idx_t required_weight) {
		if (max_total_weight == 0) {
			return;
		}

		// Evict LRU entries until we have enough space
		while (!lru_list.empty() && (current_total_weight + required_weight > max_total_weight)) {
			const auto &stale_key = lru_list.back();
			auto stale_it = entry_map.find(stale_key);
			if (stale_it != entry_map.end()) {
				DeleteImpl(stale_it);
			} else {
				// Should not happen, but be defensive
				lru_list.pop_back();
			}
		}
	}

	idx_t max_total_weight;
	idx_t current_total_weight;
	EntryMap entry_map;
	std::list<Key> lru_list;
};

} // namespace duckdb
