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

#include "iresearch/io/cache/object_cache.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <mutex>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/session_memory.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/lru_cache.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

ObjectCacheEntry::~ObjectCacheEntry() {
  if (auto bytes = reserved.load(std::memory_order_relaxed)) {
    BlockAllocator::Get().AddDeallocated(bytes);
    auto& pool = BufferPool::Get();
    pool.Free(pool.Root(), MemoryTag::OBJECT_CACHE, bytes);
  }
}

SharedBudget::Failure ObjectCacheEntry::TryReserve() {
  if (reserved.load(std::memory_order_relaxed)) {
    return {};
  }
  const auto bytes = UnaccountedMemory();
  if (!bytes) {
    return {};
  }
  auto& pool = BufferPool::Get();
  if (const auto failure =
        pool.TryCharge(pool.Root(), MemoryTag::OBJECT_CACHE, bytes)) {
    return failure;
  }
  idx_t expected = 0;
  if (!reserved.compare_exchange_strong(expected, bytes,
                                        std::memory_order_relaxed)) {
    pool.Free(pool.Root(), MemoryTag::OBJECT_CACHE, bytes);
  }
  return {};
}

class PersistentObjects {
  struct Entry {
    std::once_flag once;
    std::shared_ptr<void> value;
  };

 public:
  std::shared_ptr<void> Get(object_cache::KeyView key) {
    const absl::ReaderMutexLock guard(mutex);
    const auto entry = entries.find(key);
    return entry == entries.end() ? nullptr : entry->second->value;
  }

  std::shared_ptr<void> GetOrCreate(
    object_cache::KeyView key,
    absl::FunctionRef<std::shared_ptr<void>()> create) {
    std::shared_ptr<Entry> entry;
    {
      const absl::ReaderMutexLock guard(mutex);
      if (auto it = entries.find(key); it != entries.end()) {
        entry = it->second;
      }
    }
    if (!entry) {
      const absl::MutexLock guard(mutex);
      entry =
        entries.try_emplace(object_cache::Key{key}, std::make_shared<Entry>())
          .first->second;
    }
    std::call_once(entry->once, [&] {
      auto value = create();
      const absl::MutexLock guard(mutex);
      entry->value = std::move(value);
    });
    return entry->value;
  }

  void Clear() {
    decltype(entries) dropped;
    const absl::MutexLock guard(mutex);
    entries.swap(dropped);
  }

 private:
  absl::Mutex mutex;
  irs::containers::FlatHashMap<object_cache::Key, std::shared_ptr<Entry>,
                               object_cache::KeyHash, object_cache::KeyEqual>
    entries ABSL_GUARDED_BY(mutex);
};

class ObjectCache final {
 public:
  using Key = object_cache::Key;
  using KeyView = object_cache::KeyView;

  PersistentObjects* Persistent() {
    std::call_once(init,
                   [&] { persistent = std::make_unique<PersistentObjects>(); });
    return closed ? nullptr : persistent.get();
  }

  std::shared_ptr<ObjectCacheEntry> Get(KeyView key);
  void Put(Key key, std::shared_ptr<ObjectCacheEntry> value,
           const GlobalObjectCache::Handle& self);
  void Delete(KeyView key);
  size_t GetEntryCount() const;
  idx_t Bytes(CacheRank rank) const noexcept {
    return bytes_per_rank[std::to_underlying(rank)].load(
      std::memory_order_relaxed);
  }
  idx_t LastingBytes() const noexcept {
    return Bytes(CacheRank::Object) + Bytes(CacheRank::DecodedData);
  }
  idx_t Occupancy() const noexcept {
    return LastingBytes() + Bytes(CacheRank::DerivedData);
  }
  void Clear();
  bool Evict(std::optional<idx_t> target_bytes, bool wait, idx_t& freed,
             size_t keep = 0, CacheRank down_to = CacheRank::Object);

 private:
  using Lru = SharedLruCache<Key, ObjectCacheEntry, KeyView>;

  void UpdateBytes();

  mutable absl::Mutex mutex;
  std::once_flag init;
  std::unique_ptr<PersistentObjects> persistent;
  Lru lru;
  std::array<std::atomic<idx_t>, magic_enum::enum_count<CacheRank>()>
    bytes_per_rank{};
  idx_t evicting ABSL_GUARDED_BY(mutex) = 0;
  std::atomic<bool> closed{false};
};

std::shared_ptr<ObjectCacheEntry> ObjectCache::Get(KeyView key) {
  const absl::ReaderMutexLock lock(mutex);
  auto value = lru.Get(key);
  if (value) {
    SDB_PARK_ONCE_ON_FAILURE("object_cache_hit");
  }
  return value;
}

void ObjectCache::Put(Key key, std::shared_ptr<ObjectCacheEntry> value,
                      const GlobalObjectCache::Handle& self) {
  if (!value || closed.load(std::memory_order_relaxed)) {
    return;
  }
  const auto bytes = value->GetEstimatedCacheMemory();
  const auto rank = value->Rank();
  auto& cache = GlobalObjectCache::Get();
  auto& pool = BufferPool::Get();
  if (!bytes || bytes > cache.GetMaxMemory() ||
      value->UnaccountedMemory() > pool.GetMaxMemory()) {
    Delete(key);
    return;
  }
  {
    std::optional<BufferPool::EvictionProgress::Scope> scope;
    const auto charge = [&] {
      scope.emplace(pool.GetCacheProgress());
      const auto failure = value->TryReserve();
      if (failure) {
        scope.reset();
      }
      return failure;
    };
    const auto reserved = [&] {
      try {
        return !(rank == CacheRank::DerivedData
                   ? charge()
                   : pool.Reclaim(charge, self, rank == CacheRank::Object));
      } catch (const OutOfMemoryException&) {
        return false;
      }
    }();
    if (!reserved) {
      Delete(key);
      return;
    }
    scope->reclaimed = true;
    auto pending = Lru::Prepare(std::move(key), std::move(value), bytes, rank);
    SDB_PARK_ONCE_ON_FAILURE("object_cache_before_insert");
    const absl::MutexLock lock(mutex);
    if (closed) {
      return;
    }
    lru.Put(pending);
    UpdateBytes();
  }
  cache.Evict(bytes <= cache.GetMaxMemory() ? this : nullptr, std::nullopt);
}

bool ObjectCache::Evict(std::optional<idx_t> target_bytes, bool wait,
                        idx_t& freed, size_t keep, CacheRank down_to) {
  Lru::Entries removed;
  std::unique_lock<absl::Mutex> lock(mutex, std::defer_lock);
  if (wait) {
    lock.lock();
  } else if (!lock.try_lock()) {
    return false;
  }
  D_ASSERT(!target_bytes || *target_bytes > freed);
  const auto bytes =
    target_bytes ? *target_bytes - freed : GlobalObjectCache::Get().Excess();
  if (const auto evicted = lru.EvictOldest(
        bytes, removed, keep, static_cast<bool>(target_bytes), down_to)) {
    BufferPool::EvictionProgress::Scope scope(
      BufferPool::Get().GetCacheProgress());
    scope.reclaimed = true;
    UpdateBytes();
    freed += evicted;
    mutex.AssertHeld();
    ++evicting;
    lock.unlock();
    SDB_PARK_ONCE_ON_FAILURE("object_cache_before_destroy");
    removed.clear();
    lock.lock();
    --evicting;
  }
  return true;
}

void ObjectCache::Delete(KeyView key) {
  std::optional<BufferPool::EvictionProgress::Scope> scope;
  Lru::Entries removed;
  const absl::MutexLock lock(mutex);
  if (lru.Delete(key, removed)) {
    scope.emplace(BufferPool::Get().GetCacheProgress()).reclaimed = true;
    UpdateBytes();
  }
}

void ObjectCache::Clear() {
  closed = true;
  std::call_once(init, [] {});
  std::optional<BufferPool::EvictionProgress::Scope> scope;
  Lru::Entries removed;
  {
    const absl::MutexLock lock(mutex);
    mutex.Await(absl::Condition(
      +[](const idx_t* active) { return *active == 0; }, &evicting));
    lru.Clear(removed);
    if (!removed.empty()) {
      scope.emplace(BufferPool::Get().GetCacheProgress()).reclaimed = true;
    }
    UpdateBytes();
  }
  if (persistent) {
    persistent->Clear();
  }
}

size_t ObjectCache::GetEntryCount() const {
  const absl::MutexLock lock(mutex);
  return lru.Size();
}

void ObjectCache::UpdateBytes() {
  auto& cache = GlobalObjectCache::Get();
  for (const auto rank : magic_enum::enum_values<CacheRank>()) {
    const auto now = lru.Weight(rank);
    if (const auto old = bytes_per_rank[std::to_underlying(rank)].exchange(
          now, std::memory_order_relaxed);
        old != now) {
      (rank == CacheRank::Object ? cache.object_memory : cache.decoded_memory)
        .fetch_add(now - old);
    }
  }
}

GlobalObjectCache::GlobalObjectCache()
  : max_memory(DefaultMaxMemory(BufferPool::Get().GetMaxMemory())) {}

GlobalObjectCache& GlobalObjectCache::Get() {
  static absl::NoDestructor<GlobalObjectCache> cache;
  return *cache;
}

GlobalObjectCache::Scope::Scope()
  : cache(GlobalObjectCache::Get().Register()) {}

GlobalObjectCache::Scope::~Scope() { Close(); }

void GlobalObjectCache::Scope::Close() {
  if (cache) {
    GlobalObjectCache::Get().Unregister(cache);
    cache.reset();
  }
}

std::shared_ptr<ObjectCache> GlobalObjectCache::Register() {
  auto cache = std::make_shared<ObjectCache>();
  const absl::MutexLock lock(mutex);
  caches.push_back(cache);
  snapshot.reset();
  return cache;
}

void GlobalObjectCache::Unregister(const std::shared_ptr<ObjectCache>& cache) {
  cache->Clear();
  const absl::MutexLock lock(mutex);
  std::erase(caches, cache);
  snapshot.reset();
}

std::shared_ptr<void> GlobalObjectCache::GetPersistent(
  const Handle& target, object_cache::KeyView key) {
  auto* objects = target.cache->Persistent();
  return objects ? objects->Get(key) : nullptr;
}

std::shared_ptr<void> GlobalObjectCache::GetOrCreatePersistent(
  const Handle& target, object_cache::KeyView key,
  absl::FunctionRef<std::shared_ptr<void>()> create) {
  auto* objects = target.cache->Persistent();
  if (!objects) {
    throw ConnectionException("Cannot create objects in a closed database");
  }
  return objects->GetOrCreate(key, create);
}

std::shared_ptr<ObjectCacheEntry> GlobalObjectCache::GetObject(
  const Handle& target, object_cache::KeyView key) {
  return target.cache->Get(key);
}

void GlobalObjectCache::PutObject(const Handle& target, object_cache::Key key,
                                  std::shared_ptr<ObjectCacheEntry> value) {
  target.cache->Put(std::move(key), std::move(value), target);
}

void GlobalObjectCache::DeleteObject(const Handle& target,
                                     object_cache::KeyView key) {
  target.cache->Delete(key);
}

size_t GlobalObjectCache::GetEntryCount(const Handle& target) const {
  return target.cache->GetEntryCount();
}

bool GlobalObjectCache::CanAdmit(const Handle& target, idx_t bytes,
                                 bool scan) const {
  const auto limit = GetMaxMemory();
  const auto room = scan ? limit / 2 : limit;
  return bytes && bytes <= room && target &&
         target.cache->LastingBytes() <= room - bytes;
}

idx_t GlobalObjectCache::ShareOfMemory() const {
  return std::min(GetMaxMemory(),
                  BufferPool::Get().GetMaxMemory() / MEMORY_LIMIT_DIVISOR);
}

bool GlobalObjectCache::HasRoom(const idx_t bytes) const {
  return GetCurrentMemory() + bytes <= ShareOfMemory();
}

void GlobalObjectCache::Hold(idx_t& holders, const idx_t bytes,
                             SessionMemory& session) {
  if (std::atomic_ref(holders).fetch_add(1, std::memory_order_relaxed) == 0) {
    held_memory.fetch_add(bytes, std::memory_order_relaxed);
  }
  session.held_dictionaries.fetch_add(bytes, std::memory_order_relaxed);
}

void GlobalObjectCache::Release(idx_t& holders, const idx_t bytes,
                                SessionMemory& session) {
  if (std::atomic_ref(holders).fetch_sub(1, std::memory_order_relaxed) == 1) {
    held_memory.fetch_sub(bytes, std::memory_order_relaxed);
  }
  session.held_dictionaries.fetch_sub(bytes, std::memory_order_relaxed);
}

bool GlobalObjectCache::HoldsTooMuch(const SessionMemory& session) const {
  return held_memory.load(std::memory_order_relaxed) > ShareOfMemory() ||
         session.held_dictionaries.load(std::memory_order_relaxed) >
           session.budget.Limit() / MEMORY_LIMIT_DIVISOR;
}

std::optional<idx_t> GlobalObjectCache::ExplicitMaxMemory() const {
  const absl::MutexLock lock(mutex);
  return explicit_max_memory ? std::optional<idx_t>(GetMaxMemory())
                             : std::nullopt;
}

void GlobalObjectCache::SetMaxMemory(std::optional<idx_t> bytes) {
  if (bytes) {
    SetMaxMemory(*bytes);
  } else {
    SetAutomaticMaxMemory(BufferPool::Get().GetMaxMemory());
  }
}

void GlobalObjectCache::SetMaxMemory(idx_t bytes) {
  UpdateMaxMemory(bytes, LimitMode::Explicit);
}

void GlobalObjectCache::SetAutomaticMaxMemory(idx_t maximum_memory) {
  UpdateMaxMemory(DefaultMaxMemory(maximum_memory), LimitMode::Automatic);
}

void GlobalObjectCache::FollowMemoryLimit(idx_t maximum_memory) {
  UpdateMaxMemory(DefaultMaxMemory(maximum_memory), LimitMode::Follow);
}

void GlobalObjectCache::UpdateMaxMemory(idx_t bytes, LimitMode mode) {
  {
    const absl::MutexLock lock(mutex);
    if (mode == LimitMode::Follow && explicit_max_memory) {
      return;
    }
    explicit_max_memory = mode == LimitMode::Explicit;
    max_memory = bytes;
  }
  Evict(nullptr, std::nullopt);
}

idx_t GlobalObjectCache::Excess() const {
  const auto limit = GetMaxMemory();
  const auto used = GetCurrentMemory();
  return used > limit ? used - limit : 0;
}

idx_t GlobalObjectCache::EvictToReduceMemory(idx_t target_bytes,
                                             const Handle& requester) {
  if (!GetCurrentMemory()) {
    return 0;
  }
  return Evict(requester.cache.get(), target_bytes);
}

idx_t GlobalObjectCache::EvictDecodedData(idx_t target_bytes, idx_t keep_bytes,
                                          const Handle& requester) {
  const auto decoded = decoded_memory.load();
  const auto kept = keep_bytes + held_memory.load(std::memory_order_relaxed);
  if (decoded <= kept) {
    return 0;
  }
  return Evict(requester.cache.get(), std::min(target_bytes, decoded - kept),
               CacheRank::DecodedData);
}

idx_t GlobalObjectCache::Evict(ObjectCache* requester,
                               std::optional<idx_t> target_bytes,
                               CacheRank down_to) {
  idx_t freed = 0;
  const auto needed = [&] {
    return target_bytes ? freed < *target_bytes : Excess() != 0;
  };

  if (!needed()) {
    return 0;
  }
  absl::InlinedVector<ObjectCache*, 4> retry;
  if (requester && target_bytes &&
      !requester->Evict(target_bytes, false, freed, 0, down_to)) {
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
  for (const auto& cache : *candidates) {
    if (needed() && cache->Bytes(CacheRank::DerivedData) != 0) {
      cache->Evict(target_bytes, !target_bytes, freed, 0,
                   CacheRank::DerivedData);
    }
  }
  if (!target_bytes) {
    const auto fullest =
      absl::c_max_element(*candidates, [](const auto& lhs, const auto& rhs) {
        return lhs->Occupancy() < rhs->Occupancy();
      });
    start = fullest - candidates->begin();
  }
  for (size_t i = 0; i < candidates->size() && needed(); ++i) {
    auto* cache = (*candidates)[(start + i) % candidates->size()].get();
    if (!target_bytes) {
      cache->Evict(target_bytes, true, freed, cache == requester ? 1 : 0);
    } else if (cache != requester &&
               !cache->Evict(target_bytes, false, freed, 0, down_to)) {
      retry.push_back(cache);
    }
  }
  for (auto* cache : retry) {
    if (!needed()) {
      break;
    }
    cache->Evict(target_bytes, true, freed, 0, down_to);
  }
  return freed;
}

}  // namespace duckdb
