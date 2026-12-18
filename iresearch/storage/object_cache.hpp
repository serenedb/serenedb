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
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"

#include <absl/base/no_destructor.h>
#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
class DatabaseInstance;

struct BufferPoolPayload {
	BufferPoolPayload(TempBufferPoolReservation &&res, const DatabaseInstance *owner)
	    : reservation(std::move(res)), owner(owner) {
	}
	idx_t GetWeight() const {
		return reservation.size;
	}
	TempBufferPoolReservation reservation;
	const DatabaseInstance *owner;
};

//! ObjectCache is the base class for objects caches in DuckDB
class ObjectCacheEntry {
public:
	virtual ~ObjectCacheEntry() {
	}

	virtual std::string GetObjectType() = 0;

	//! Get the rough cache memory usage in bytes for this entry.
	//! Used for eviction decisions.
	virtual optional_idx GetEstimatedCacheMemory() const = 0;
};

class ObjectCache {
public:
	//! Default max memory 8GiB.
	static constexpr idx_t DEFAULT_MAX_MEMORY = 8ULL * 1024 * 1024 * 1024;
	static constexpr idx_t MIN_AUTOMATIC_MAX_MEMORY = 256ULL * 1024 * 1024;
	static idx_t DefaultMaxMemory(idx_t maximum_memory) {
		if (maximum_memory == DConstants::INVALID_INDEX) {
			return DEFAULT_MAX_MEMORY;
		}
		return MaxValue<idx_t>(MIN_AUTOMATIC_MAX_MEMORY, maximum_memory / 8);
	}

	ObjectCache() : lru_cache(DefaultMaxMemory(BufferPool::Get().GetMaxMemory())) {
	}
	ObjectCache(const ObjectCache &) = delete;
	ObjectCache &operator=(const ObjectCache &) = delete;

	static ObjectCache &Get() {
		static absl::NoDestructor<ObjectCache> cache;
		return *cache;
	}

	std::shared_ptr<ObjectCacheEntry> GetObject(std::string_view key) {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.Get(key);
	}

	template <class T>
	std::shared_ptr<T> Get(std::string_view key) {
		std::shared_ptr<ObjectCacheEntry> object = GetObject(key);
		if (!object || object->GetObjectType() != T::ObjectType()) {
			return nullptr;
		}
		return irs::utils::downCast<T>(object);
	}

	void Put(const DatabaseInstance &owner, std::string key, std::shared_ptr<ObjectCacheEntry> value) {
		if (!value) {
			return;
		}

		const auto memory = value->GetEstimatedCacheMemory().GetIndex();
		const absl::MutexLock lock(lock_mutex);
		lru_cache.Put(std::move(key), std::move(value), TempBufferPoolReservation(MemoryTag::OBJECT_CACHE, memory),
		              &owner);
	}

	void Delete(std::string_view key) {
		const absl::MutexLock lock(lock_mutex);
		lru_cache.Delete(key);
	}

	void DeleteOwnedBy(const DatabaseInstance &owner) {
		const absl::MutexLock lock(lock_mutex);
		lru_cache.DeleteOwnedBy(&owner);
	}

	//! Variants of the methods above for a key that only means something within its database and for its type, e.g.
	//! a file path
	template <class T>
	std::shared_ptr<T> GetWithTypePrefix(const DatabaseInstance &owner, std::string_view key) {
		return Get<T>(MakeCacheKey<T>(owner, key));
	}

	template <class T>
	void PutWithTypePrefix(const DatabaseInstance &owner, std::string_view key,
	                       std::shared_ptr<ObjectCacheEntry> value) { // NOLINT(performance-unnecessary-value-param)
		Put(owner, MakeCacheKey<T>(owner, key), std::move(value));
	}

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
		return lru_cache.Size();
	}
	bool IsEmpty() const {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.IsEmpty();
	}

	idx_t EvictToReduceMemory(idx_t target_bytes) {
		const absl::MutexLock lock(lock_mutex);
		return lru_cache.EvictToReduceAtLeast(target_bytes);
	}

private:
	template <class T>
	static std::string MakeCacheKey(const DatabaseInstance &owner, std::string_view key) {
		return absl::StrCat(T::ObjectType(), "-", absl::Hex(&owner), "-", key);
	}

private:
	mutable absl::Mutex lock_mutex;
	SharedLruCache<std::string, ObjectCacheEntry, duckdb::BufferPoolPayload> lru_cache;
	bool explicit_max_memory = false;
};

} // namespace duckdb
