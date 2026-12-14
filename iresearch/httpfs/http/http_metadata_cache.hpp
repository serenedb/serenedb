#pragma once
#include "iresearch/httpfs/http/http_object_version.hpp"

#include "iresearch/common/atomic.hpp"
#include <chrono>
#include <list>
#include <absl/synchronization/mutex.h>
#include <optional>
#include "iresearch/common/types.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"

#include <stddef.h>
#include <string>

namespace duckdb {

struct HTTPMetadataCacheEntry {
	idx_t length;
	timestamp_t last_modified;
	std::string etag;
	//! Freshness deadline (exclusive); unset means the server provides no freshness information.
	std::optional<timestamp_t> cache_valid_until;
	HTTPObjectVersion object_version;
	irs::containers::NodeHashMap<std::string, std::string> properties;
};

enum class HTTPMetadataCacheMode : uint8_t { GLOBAL, QUERY_LOCAL };

//! Simple cache with a max age for an entry to be valid
class HTTPMetadataCache : public ClientContextState {
public:
	explicit HTTPMetadataCache(HTTPMetadataCacheMode mode_p) : mode(mode_p) {
	}

public:
	bool OverridesResponseCachePolicy() const {
		return mode == HTTPMetadataCacheMode::GLOBAL;
	}

	void Insert(const std::string &path, HTTPMetadataCacheEntry val) ABSL_LOCKS_EXCLUDED(lock) {
		absl::MutexLock guard(lock);
		map[path] = std::move(val);
	}

	void Erase(const std::string &path) ABSL_LOCKS_EXCLUDED(lock) {
		absl::MutexLock guard(lock);
		map.erase(path);
	}

	bool Find(const std::string &path, HTTPMetadataCacheEntry &ret_val) const ABSL_LOCKS_EXCLUDED(lock) {
		absl::MutexLock guard(lock);
		auto lookup = map.find(path);
		if (lookup == map.end()) {
			return false;
		}
		if (!OverridesResponseCachePolicy() && lookup->second.cache_valid_until &&
		    Timestamp::GetCurrentTimestamp() >= *lookup->second.cache_valid_until) {
			map.erase(lookup);
			return false;
		}
		ret_val = lookup->second;
		return true;
	}

	void Clear() ABSL_LOCKS_EXCLUDED(lock) {
		absl::MutexLock guard(lock);
		map.clear();
	}

	//! Called by the ClientContext when the current query ends
	void QueryEnd(ClientContext &context) override {
		if (mode == HTTPMetadataCacheMode::QUERY_LOCAL) {
			Clear();
		}
	}

private:
	//! Cache policy
	const HTTPMetadataCacheMode mode;

	//! Cached metadata
	mutable absl::Mutex lock;
	mutable irs::containers::NodeHashMap<std::string, HTTPMetadataCacheEntry> map ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
