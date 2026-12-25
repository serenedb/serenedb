//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/shared_object_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/type_id.hpp"

#include <concepts>
#include <functional>
#include <memory>
#include <string_view>
#include <utility>

namespace duckdb {

class SharedObjectCache {
public:
	SharedObjectCache();
	~SharedObjectCache();

	//! Return the live entry interned under T's (type, key), building it if absent. `build` returns unique_ptr<T>
	//! and runs without holding any cache lock (building can be slow).
	template <std::derived_from<ObjectCacheEntry> T, typename Build>
	std::shared_ptr<T> GetOrBuild(std::string_view key, Build &&build) {
		return irs::utils::downCast<T>(GetOrBuildInternal({irs::Type<T>::id(), key}, [&] {
			return std::forward<Build>(build)();
		}));
	}

	//! Return the live entry interned under T's (type, key), or nullptr.
	template <std::derived_from<ObjectCacheEntry> T>
	std::shared_ptr<T> Get(std::string_view key) {
		return irs::utils::downCast<T>(GetInternal({irs::Type<T>::id(), key}));
	}

	//! Number of live entries.
	idx_t GetEntryCount() const;
	//! Total bytes currently reserved in the buffer pool by live entries.
	idx_t GetMemoryUsage() const;

private:
	struct Slot;
	struct Registry;
	struct Deleter;

	std::shared_ptr<ObjectCacheEntry> ClaimSlot(object_cache::KeyView lookup);
	std::shared_ptr<ObjectCacheEntry> GetOrBuildInternal(
	    object_cache::KeyView lookup, const std::function<std::unique_ptr<ObjectCacheEntry>()> &build);
	std::shared_ptr<ObjectCacheEntry> GetInternal(object_cache::KeyView lookup);

private:
	//! Held via shared_ptr by the cache and by every entry's deleter, so an entry released after the cache's
	//! destruction still finds a live registry.
	std::shared_ptr<Registry> registry;
};

} // namespace duckdb
