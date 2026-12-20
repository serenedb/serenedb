//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/object_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/type_id.hpp"

#include <absl/base/no_destructor.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <concepts>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace duckdb {

class DatabaseInstance;
class ObjectCache;

class ObjectCacheEntry {
public:
	virtual ~ObjectCacheEntry() = default;
	virtual optional_idx GetEstimatedCacheMemory() const = 0;
};

class GlobalObjectCache final {
	friend class absl::NoDestructor<GlobalObjectCache>;
	friend class DatabaseInstance;
	friend class ObjectCache;

public:
	class Scope final {
		friend class GlobalObjectCache;

	public:
		Scope();
		~Scope();
		Scope(const Scope &) = delete;
		Scope &operator=(const Scope &) = delete;

	private:
		std::shared_ptr<ObjectCache> cache;
	};

	static GlobalObjectCache &Get();

	template <std::derived_from<ObjectCacheEntry> T>
	std::shared_ptr<T> Get(const DatabaseInstance &db, std::string_view key, const Scope *scope = nullptr) {
		return irs::utils::downCast<T>(GetObject(db, scope, irs::Type<T>::id(), key));
	}

	template <typename T>
		requires (!std::derived_from<T, ObjectCacheEntry>)
	std::shared_ptr<T> Get(const DatabaseInstance &db, std::string_view key = {}) {
		return std::static_pointer_cast<T>(GetPersistent(db, irs::Type<T>::id(), key));
	}

	template <typename T, typename... Args>
		requires (!std::derived_from<T, ObjectCacheEntry>)
	std::shared_ptr<T> GetOrCreate(const DatabaseInstance &db, std::string_view key = {}, Args &&...args) {
		if (auto object = Get<T>(db, key)) {
			return object;
		}
		std::string owned_key {key};
		auto created = std::make_shared<T>(std::forward<Args>(args)...);
		return std::static_pointer_cast<T>(
		    InsertPersistent(db, irs::Type<T>::id(), std::move(owned_key), std::move(created)));
	}

	template <std::derived_from<ObjectCacheEntry> T>
	void Put(const DatabaseInstance &db, std::string key, std::shared_ptr<T> value, const Scope *scope = nullptr) {
		PutObject(db, scope, irs::Type<T>::id(), std::move(key), std::move(value));
	}

	template <std::derived_from<ObjectCacheEntry> T>
	void Delete(const DatabaseInstance &db, std::string_view key, const Scope *scope = nullptr) {
		DeleteObject(db, scope, irs::Type<T>::id(), key);
	}

	bool CanAdmit(idx_t bytes, bool scan = false) const {
		const auto limit = GetMaxMemory();
		const auto room = scan ? limit / 2 : limit;
		return bytes <= room && GetCurrentMemory() <= room - bytes;
	}

	idx_t EvictToReduceMemory(idx_t target_bytes, optional_ptr<const DatabaseInstance> requester = nullptr);
	size_t GetEntryCount(const DatabaseInstance &db) const;

	static constexpr idx_t DEFAULT_MAX_MEMORY = 8ULL * 1024 * 1024 * 1024;
	static constexpr idx_t MIN_AUTOMATIC_MAX_MEMORY = 256ULL * 1024 * 1024;
	static idx_t DefaultMaxMemory(idx_t maximum_memory) {
		if (maximum_memory == DConstants::INVALID_INDEX) {
			return DEFAULT_MAX_MEMORY;
		}
		return MaxValue<idx_t>(MIN_AUTOMATIC_MAX_MEMORY, maximum_memory / 8);
	}

	idx_t GetMaxMemory() const {
		return max_memory.load();
	}
	idx_t GetCurrentMemory() const {
		return current_memory.load();
	}
	void SetMaxMemory(idx_t max_memory);
	void SetAutomaticMaxMemory(idx_t maximum_memory);
	void FollowMemoryLimit(idx_t maximum_memory);

private:
	GlobalObjectCache();
	std::shared_ptr<ObjectCache> Register();
	void Unregister(const std::shared_ptr<ObjectCache> &cache);
	static ObjectCache &SelectCache(const DatabaseInstance &db, const Scope *scope = nullptr);
	std::shared_ptr<void> GetPersistent(const DatabaseInstance &db, irs::TypeInfo::type_id type, std::string_view key);
	std::shared_ptr<void> InsertPersistent(const DatabaseInstance &db, irs::TypeInfo::type_id type, std::string key,
	                                       std::shared_ptr<void> value);
	std::shared_ptr<ObjectCacheEntry> GetObject(const DatabaseInstance &db, const Scope *scope,
	                                            irs::TypeInfo::type_id type, std::string_view key);
	void PutObject(const DatabaseInstance &db, const Scope *scope, irs::TypeInfo::type_id type, std::string key,
	               std::shared_ptr<ObjectCacheEntry> value);
	void DeleteObject(const DatabaseInstance &db, const Scope *scope, irs::TypeInfo::type_id type, std::string_view key);
	idx_t Excess() const;
	idx_t Evict(ObjectCache *requester, std::optional<idx_t> target_bytes);

	using Caches = std::vector<std::shared_ptr<ObjectCache>>;
	absl::Mutex mutex;
	Caches caches;
	std::shared_ptr<const Caches> snapshot;
	size_t next = 0;
	bool explicit_max_memory = false;
	std::atomic<idx_t> max_memory;
	std::atomic<idx_t> current_memory {0};
};

} // namespace duckdb
