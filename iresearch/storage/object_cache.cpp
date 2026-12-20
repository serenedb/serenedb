#include "iresearch/storage/object_cache.hpp"

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/lru_cache.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <mutex>

namespace duckdb {

class ObjectCache final {
public:
	using Key = std::pair<irs::TypeInfo::type_id, std::string>;
	using KeyView = std::pair<irs::TypeInfo::type_id, std::string_view>;

	std::shared_ptr<void> GetPersistent(KeyView key) const;
	std::shared_ptr<void> InsertPersistent(Key key, std::shared_ptr<void> value);
	std::shared_ptr<ObjectCacheEntry> Get(KeyView key);
	void Put(Key key, std::shared_ptr<ObjectCacheEntry> value);
	void Delete(KeyView key);
	size_t GetEntryCount() const;
	void Clear();
	bool Evict(std::optional<idx_t> target_bytes, bool wait, idx_t &freed);

private:
	struct KeyHash {
		using is_transparent = void;

		size_t operator()(KeyView key) const noexcept {
			return absl::HashOf(key);
		}
	};

	struct KeyEqual {
		using is_transparent = void;

		bool operator()(KeyView lhs, KeyView rhs) const noexcept {
			return lhs == rhs;
		}
	};

	using PersistentObjects = irs::containers::NodeHashMap<Key, std::shared_ptr<void>, KeyHash, KeyEqual>;
	using Lru = SharedLruCache<Key, ObjectCacheEntry, KeyView>;

	void Resize(idx_t bytes);
	idx_t EvictOldest(idx_t bytes, Lru::Entries &removed, size_t keep = 0);

	mutable absl::Mutex persistent_mutex;
	PersistentObjects persistent ABSL_GUARDED_BY(persistent_mutex);
	mutable absl::Mutex mutex;
	Lru lru;
	TempBufferPoolReservation reservation {MemoryTag::OBJECT_CACHE, 0};
};

std::shared_ptr<void> ObjectCache::GetPersistent(KeyView key) const {
	const absl::ReaderMutexLock guard(persistent_mutex);
	const auto entry = persistent.find(key);
	return entry == persistent.end() ? nullptr : entry->second;
}

std::shared_ptr<void> ObjectCache::InsertPersistent(Key key, std::shared_ptr<void> value) {
	const absl::MutexLock guard(persistent_mutex);
	return persistent.try_emplace(std::move(key), std::move(value)).first->second;
}

std::shared_ptr<ObjectCacheEntry> ObjectCache::Get(KeyView key) {
	const absl::MutexLock lock(mutex);
	auto value = lru.Get(key);
	if (value) {
		SDB_PARK_ONCE_ON_FAILURE("object_cache_hit");
	}
	return value;
}

void ObjectCache::Put(Key key, std::shared_ptr<ObjectCacheEntry> value) {
	if (!value) {
		return;
	}
	const auto bytes = value->GetEstimatedCacheMemory().GetIndex();
	auto &cache = GlobalObjectCache::Get();
	const auto limit = cache.GetMaxMemory();
	if (limit && bytes > limit) {
		Delete(key);
		return;
	}

	{
		auto pending = Lru::Prepare(std::move(key), std::move(value), bytes);
		const absl::MutexLock lock(mutex);
		const auto replaced = lru.Put(pending);
		Resize(reservation.size - replaced + bytes);
		const auto excess = cache.Excess();
		if (!excess) {
			return;
		}
		const size_t keep = bytes <= cache.GetMaxMemory() ? 1 : 0;
		if (EvictOldest(excess, pending, keep) >= excess) {
			return;
		}
	}
	cache.Evict(this, std::nullopt);
}

bool ObjectCache::Evict(std::optional<idx_t> target_bytes, bool wait, idx_t &freed) {
	Lru::Entries removed;
	std::unique_lock<absl::Mutex> lock(mutex, std::defer_lock);
	if (wait) {
		lock.lock();
	} else if (!lock.try_lock()) {
		return false;
	}
	D_ASSERT(!target_bytes || *target_bytes > freed);
	const auto bytes = target_bytes ? *target_bytes - freed : GlobalObjectCache::Get().Excess();
	freed += EvictOldest(bytes, removed);
	return true;
}

idx_t ObjectCache::EvictOldest(idx_t bytes, Lru::Entries &removed, size_t keep) {
	const auto freed = lru.EvictOldest(bytes, removed, keep);
	if (freed) {
		Resize(reservation.size - freed);
	}
	return freed;
}

void ObjectCache::Delete(KeyView key) {
	Lru::Entries removed;
	const absl::MutexLock lock(mutex);
	if (const auto bytes = lru.Delete(key, removed)) {
		Resize(reservation.size - bytes);
	}
}

void ObjectCache::Clear() {
	{
		PersistentObjects dropped;
		const absl::MutexLock guard(persistent_mutex);
		persistent.swap(dropped);
	}
	Lru::Entries removed;
	const absl::MutexLock lock(mutex);
	lru.Clear(removed);
	Resize(0);
}

size_t ObjectCache::GetEntryCount() const {
	const absl::MutexLock lock(mutex);
	return lru.Size();
}

void ObjectCache::Resize(idx_t bytes) {
	auto &total = GlobalObjectCache::Get().current_memory;
	const auto old = reservation.size;
	reservation.Resize(bytes);
	if (bytes > old) {
		total.fetch_add(bytes - old);
	} else if (bytes < old) {
		total.fetch_sub(old - bytes);
	}
}

GlobalObjectCache::GlobalObjectCache() : max_memory(DefaultMaxMemory(BufferPool::Get().GetMaxMemory())) {
}

GlobalObjectCache &GlobalObjectCache::Get() {
	static absl::NoDestructor<GlobalObjectCache> cache;
	return *cache;
}

GlobalObjectCache::Scope::Scope() : cache(GlobalObjectCache::Get().Register()) {
}

GlobalObjectCache::Scope::~Scope() {
	GlobalObjectCache::Get().Unregister(cache);
}

std::shared_ptr<ObjectCache> GlobalObjectCache::Register() {
	auto cache = std::make_shared<ObjectCache>();
	const absl::MutexLock lock(mutex);
	caches.push_back(cache);
	snapshot.reset();
	return cache;
}

void GlobalObjectCache::Unregister(const std::shared_ptr<ObjectCache> &cache) {
	cache->Clear();
	const absl::MutexLock lock(mutex);
	std::erase(caches, cache);
	snapshot.reset();
}

ObjectCache &GlobalObjectCache::SelectCache(const DatabaseInstance &db, const Scope *scope) {
	return scope ? *scope->cache : *db.object_cache;
}

std::shared_ptr<void> GlobalObjectCache::GetPersistent(const DatabaseInstance &db, irs::TypeInfo::type_id type,
                                                      std::string_view key) {
	return SelectCache(db).GetPersistent({type, key});
}

std::shared_ptr<void> GlobalObjectCache::InsertPersistent(const DatabaseInstance &db, irs::TypeInfo::type_id type,
                                                         std::string key, std::shared_ptr<void> value) {
	return SelectCache(db).InsertPersistent({type, std::move(key)}, std::move(value));
}

std::shared_ptr<ObjectCacheEntry> GlobalObjectCache::GetObject(const DatabaseInstance &db, const Scope *scope,
                                                              irs::TypeInfo::type_id type, std::string_view key) {
	return SelectCache(db, scope).Get({type, key});
}

void GlobalObjectCache::PutObject(const DatabaseInstance &db, const Scope *scope, irs::TypeInfo::type_id type,
                                  std::string key, std::shared_ptr<ObjectCacheEntry> value) {
	SelectCache(db, scope).Put({type, std::move(key)}, std::move(value));
}

void GlobalObjectCache::DeleteObject(const DatabaseInstance &db, const Scope *scope, irs::TypeInfo::type_id type,
                                     std::string_view key) {
	SelectCache(db, scope).Delete({type, key});
}

size_t GlobalObjectCache::GetEntryCount(const DatabaseInstance &db) const {
	return SelectCache(db).GetEntryCount();
}

void GlobalObjectCache::SetMaxMemory(idx_t bytes) {
	{
		const absl::MutexLock lock(mutex);
		explicit_max_memory = true;
		max_memory = bytes;
	}
	Evict(nullptr, std::nullopt);
}

void GlobalObjectCache::SetAutomaticMaxMemory(idx_t maximum_memory) {
	{
		const absl::MutexLock lock(mutex);
		explicit_max_memory = false;
		max_memory = DefaultMaxMemory(maximum_memory);
	}
	Evict(nullptr, std::nullopt);
}

void GlobalObjectCache::FollowMemoryLimit(idx_t maximum_memory) {
	{
		const absl::MutexLock lock(mutex);
		if (explicit_max_memory) {
			return;
		}
		max_memory = DefaultMaxMemory(maximum_memory);
	}
	Evict(nullptr, std::nullopt);
}

idx_t GlobalObjectCache::Excess() const {
	const auto limit = GetMaxMemory();
	const auto used = GetCurrentMemory();
	return limit && used > limit ? used - limit : 0;
}

idx_t GlobalObjectCache::EvictToReduceMemory(idx_t target_bytes, optional_ptr<const DatabaseInstance> requester) {
	if (!GetCurrentMemory()) {
		return 0;
	}
	return Evict(requester ? &SelectCache(*requester) : nullptr, target_bytes);
}

idx_t GlobalObjectCache::Evict(ObjectCache *requester, std::optional<idx_t> target_bytes) {
	idx_t freed = 0;
	const auto needed = [&] {
		return target_bytes ? freed < *target_bytes : Excess() != 0;
	};

	if (!needed()) {
		return 0;
	}
	absl::InlinedVector<ObjectCache *, 4> retry;
	if (requester && target_bytes && !requester->Evict(target_bytes, false, freed)) {
		retry.push_back(requester);
	}
	if (!needed()) {
		return freed;
	}

	std::shared_ptr<const Caches> candidates;
	size_t start;
	{
		const absl::MutexLock lock(mutex);
		if (!snapshot) {
			snapshot = std::make_shared<const Caches>(caches);
		}
		candidates = snapshot;
		start = next++;
	}
	for (size_t i = 0; i < candidates->size() && needed(); ++i) {
		auto *cache = (*candidates)[(start + i) % candidates->size()].get();
		if (cache != requester && !cache->Evict(target_bytes, false, freed)) {
			retry.push_back(cache);
		}
	}
	for (auto *cache : retry) {
		if (!needed()) {
			break;
		}
		cache->Evict(target_bytes, true, freed);
	}
	return freed;
}

} // namespace duckdb
