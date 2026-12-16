//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/object_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/lru_cache.hpp"
#include <absl/synchronization/mutex.h>
#include <string>
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"

#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
class ClientContext;

struct BufferPoolPayload {
	BufferPoolPayload(idx_t weight, TempBufferPoolReservation &&reservation)
	    : weight(weight), reservation(std::move(reservation)) {
	}
	idx_t GetWeight() const {
		return weight;
	}
	idx_t weight;
	TempBufferPoolReservation reservation;
};

// Forward declaration.
class BufferPool;

//! ObjectCache is the base class for objects caches in DuckDB
class ObjectCacheEntry {
public:
	virtual ~ObjectCacheEntry() {
	}

	virtual std::string GetObjectType() = 0;

	//! Get the rough cache memory usage in bytes for this entry.
	//! Used for eviction decisions. Return invalid index to prevent eviction.
	virtual optional_idx GetEstimatedCacheMemory() const = 0;

	virtual bool CountsOwnMemory() const {
		return false;
	}
};

class ObjectCache {
public:
	//! Default max memory 8GiB for non-evictable cache entries.
	static constexpr idx_t DEFAULT_MAX_MEMORY = 8ULL * 1024 * 1024 * 1024;
	static constexpr idx_t MIN_AUTOMATIC_MAX_MEMORY = 256ULL * 1024 * 1024;
	static idx_t DefaultMaxMemory(idx_t maximum_memory) {
		if (maximum_memory == DConstants::INVALID_INDEX) {
			return DEFAULT_MAX_MEMORY;
		}
		return MaxValue<idx_t>(MIN_AUTOMATIC_MAX_MEMORY, maximum_memory / 8);
	}

	explicit ObjectCache(BufferPool &buffer_pool_p) : ObjectCache(DEFAULT_MAX_MEMORY, buffer_pool_p) {
	}

	ObjectCache(idx_t max_memory, BufferPool &buffer_pool_p) : lru_cache(max_memory), buffer_pool(buffer_pool_p) {
	}

	std::shared_ptr<ObjectCacheEntry> GetObject(std::string_view key) {
		const absl::MutexLock lock(lock_mutex);
		return FindObject(key);
	}

	template <class T>
	std::shared_ptr<T> Get(std::string_view key) {
		std::shared_ptr<ObjectCacheEntry> object = GetObject(key);
		if (!object || object->GetObjectType() != T::ObjectType()) {
			return nullptr;
		}
		return irs::utils::downCast<T>(object);
	}

	template <class T, class... ARGS>
	std::shared_ptr<T> GetOrCreate(std::string_view key, ARGS &&... args) {
		auto object = GetObject(key);
		if (!object) {
			auto created = std::make_shared<T>(std::forward<ARGS>(args)...);
			const absl::MutexLock lock(lock_mutex);
			object = FindObject(key);
			if (!object) {
				PutObject(std::string(key), created);
				return created;
			}
		}
		if (object->GetObjectType() != T::ObjectType()) {
			return nullptr;
		}
		return irs::utils::downCast<T>(object);
	}

	void Put(std::string key, std::shared_ptr<ObjectCacheEntry> value) {
		if (!value) {
			return;
		}

		const absl::MutexLock lock(lock_mutex);
		PutObject(std::move(key), std::move(value));
	}

	void Delete(std::string_view key) {
		const absl::MutexLock lock(lock_mutex);
		auto iter = non_evictable_entries.find(key);
		if (iter != non_evictable_entries.end()) {
			non_evictable_entries.erase(iter);
			return;
		}
		lru_cache.Delete(key);
	}

	//! Type-prefixed variants of the methods above. These namespace the caller-provided key with the entry's
	//! ObjectType so that callers can pass a natural key (e.g. a file path) without having to build a unique
	//! cache key themselves.
	template <class T>
	std::shared_ptr<T> GetWithTypePrefix(std::string_view key) {
		return Get<T>(MakeCacheKey<T>(key));
	}

	template <class T, class... ARGS>
	std::shared_ptr<T> GetOrCreateWithTypePrefix(std::string_view key, ARGS &&... args) {
		return GetOrCreate<T>(MakeCacheKey<T>(key), std::forward<ARGS>(args)...);
	}

	template <class T>
	void PutWithTypePrefix(std::string_view key,
	                       std::shared_ptr<ObjectCacheEntry> value) { // NOLINT(performance-unnecessary-value-param)
		Put(MakeCacheKey<T>(key), std::move(value));
	}

	template <class T>
	void DeleteWithTypePrefix(std::string_view key) {
		Delete(MakeCacheKey<T>(key));
	}

	DUCKDB_API static ObjectCache &GetObjectCache(ClientContext &context);

	idx_t GetMaxMemory() const {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.Capacity();
	}
	void SetMaxMemory(idx_t max_memory) {
		const absl::MutexLock lock(lock_mutex);
		explicit_max_memory = true;
		lru_cache.SetCapacity(max_memory);
	}
	void SetAutomaticMaxMemory(idx_t maximum_memory) {
		const absl::MutexLock lock(lock_mutex);
		explicit_max_memory = false;
		lru_cache.SetCapacity(DefaultMaxMemory(maximum_memory));
	}
	void FollowMemoryLimit(idx_t maximum_memory) {
		const absl::MutexLock lock(lock_mutex);
		if (!explicit_max_memory) {
			lru_cache.SetCapacity(DefaultMaxMemory(maximum_memory));
		}
	}
	idx_t GetCurrentMemory() const {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.CurrentTotalWeight();
	}
	idx_t GetMaxMemoryRacy() const {
		return lru_cache.CapacityRacy();
	}
	idx_t GetCurrentMemoryRacy() const {
		return lru_cache.CurrentTotalWeightRacy();
	}
	size_t GetEntryCount() const {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.Size() + non_evictable_entries.size();
	}
	bool IsEmpty() const {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.IsEmpty() && non_evictable_entries.empty();
	}

	idx_t EvictToReduceMemory(idx_t target_bytes) {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.EvictToReduceAtLeast(target_bytes);
	}

private:
	//! Build the internal cache key for a typed entry by namespacing the caller-provided key with the entry's
	//! ObjectType.
	template <class T>
	static std::string MakeCacheKey(std::string_view key) {
		return absl::StrCat(T::ObjectType(), "-", key);
	}

	std::shared_ptr<ObjectCacheEntry> FindObject(std::string_view key) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock_mutex) {
		auto non_evictable_it = non_evictable_entries.find(key);
		if (non_evictable_it != non_evictable_entries.end()) {
			return non_evictable_it->second;
		}
		return lru_cache.Get(key);
	}

	void PutObject(std::string key, std::shared_ptr<ObjectCacheEntry> value) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock_mutex) {
		const auto estimated_memory = value->GetEstimatedCacheMemory();
		if (!estimated_memory.IsValid()) {
			non_evictable_entries[std::move(key)] = std::move(value);
			return;
		}
		const auto weight = estimated_memory.GetIndex();
		TempBufferPoolReservation reservation(MemoryTag::OBJECT_CACHE, buffer_pool,
		                                      value->CountsOwnMemory() ? 0 : weight);
		lru_cache.Put(std::move(key), std::move(value), weight, std::move(reservation));
	}

private:
	mutable absl::Mutex lock_mutex;
	//! LRU cache for evictable entries

	SharedLruCache<std::string, ObjectCacheEntry, duckdb::BufferPoolPayload> lru_cache;
	//! Separate storage for non-evictable entries (i.e., encryption keys)
	irs::containers::NodeHashMap<std::string, std::shared_ptr<ObjectCacheEntry>> non_evictable_entries;
	bool explicit_max_memory = false;
	//! Used to create buffer pool reservation on entries creation.
	BufferPool &buffer_pool;
};

} // namespace duckdb
