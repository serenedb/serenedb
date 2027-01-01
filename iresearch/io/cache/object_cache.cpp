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

#include <cstdio>
#include <cstdlib>

#include "iresearch/formats/column/codecs/dictionary_cache.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <mutex>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/lru_cache.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace duckdb {

static constexpr int64_t kProbeNotShort = std::numeric_limits<int64_t>::max();
static std::atomic<int64_t> probe_left{kProbeNotShort};
extern thread_local const SharedBudget* probe_decoded;
thread_local const SharedBudget* probe_decoded = nullptr;
static std::atomic<int64_t> probe_calls{0}, probe_dry{0}, probe_taken{0},
  probe_budget{0};

static int ProbeForm() {
  static const int form = [] {
    const char* x = std::getenv("BOTH");
    return x ? std::atoi(x) : 0;
  }();
  return form;
}

void ProbeReset();

void ProbeReset() {
  if (const char* path = std::getenv("BOTH_LOG"); path && probe_calls) {
    if (auto* file = std::fopen(path, "a")) {
      std::fprintf(file, "budget %ld calls %ld dry %ld taken %ld left %ld\n",
                   probe_budget.load(), probe_calls.load(), probe_dry.load(),
                   probe_taken.load(), probe_left.load());
      std::fclose(file);
    }
  }
  probe_calls = probe_dry = probe_taken = probe_budget = 0;
  probe_left = kProbeNotShort;
}

ObjectCacheEntry::~ObjectCacheEntry() {
  if (auto bytes = reserved.load(std::memory_order_relaxed)) {
    if (ProbeForm()) {
      BlockAllocator::Get().AddDeallocated(bytes);
    }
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
  using Entry = irs::Lazy<std::shared_ptr<void>>;

 public:
  std::shared_ptr<void> Get(object_cache::KeyView key) {
    const absl::ReaderMutexLock guard(mutex);
    const auto entry = entries.find(key);
    return entry != entries.end() && entry->second->Done()
             ? entry->second->Value()
             : nullptr;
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
      auto created = std::make_shared<Entry>();
      const absl::MutexLock guard(mutex);
      entry = entries.try_emplace(key, std::move(created)).first->second;
    }
    return entry->Get(create);
  }

  void Clear() {
    decltype(entries) dropped;
    const absl::MutexLock guard(mutex);
    entries.swap(dropped);
  }

 private:
  absl::Mutex mutex;
  irs::containers::FlatHashMap<object_cache::Key, std::shared_ptr<Entry>,
                               object_cache::KeyHash>
    entries ABSL_GUARDED_BY(mutex);
};

class ObjectCache final {
 public:
  using Key = object_cache::Key;
  using KeyView = object_cache::KeyView;

  PersistentObjects* Persistent() { return closed ? nullptr : &persistent; }

  std::shared_ptr<ObjectCacheEntry> Get(KeyView key);
  void Put(Key key, std::shared_ptr<ObjectCacheEntry> value,
           const GlobalObjectCache::Handle& self);
  void Delete(KeyView key);
  size_t GetEntryCount() const;
  idx_t Occupancy() const noexcept {
    return occupancy.load(std::memory_order_relaxed);
  }
  void Clear();
  bool Evict(std::optional<idx_t> target_bytes, bool wait, idx_t& freed,
             size_t keep = 0, bool only_decoded = false);

 private:
  using Lru = SharedLruCache<Key, ObjectCacheEntry, KeyView>;

  void Resize(idx_t bytes);

  mutable absl::Mutex mutex;
  PersistentObjects persistent;
  Lru lru;
  std::atomic<idx_t> occupancy{0};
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
        return !pool.Reclaim(charge, self);
      } catch (const irs::InsufficientResources&) {
        return false;
      }
    }();
    if (!reserved) {
      Delete(key);
      return;
    }
    scope->reclaimed = true;
    auto pending = Lru::Prepare(std::move(key), std::move(value), bytes);
    SDB_PARK_ONCE_ON_FAILURE("object_cache_before_insert");
    const absl::MutexLock lock(mutex);
    if (closed) {
      return;
    }
    const auto replaced = lru.Put(pending);
    Resize(Occupancy() - replaced + bytes);
  }
  cache.Evict(bytes <= cache.GetMaxMemory() ? this : nullptr, std::nullopt);
}

bool ObjectCache::Evict(std::optional<idx_t> target_bytes, bool wait,
                        idx_t& freed, size_t keep, bool only_decoded) {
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
  const auto skip = [&](const std::shared_ptr<ObjectCacheEntry>& value) {
    return (target_bytes && value.use_count() > 1) ||
           (only_decoded && !dynamic_cast<const CachedTexts*>(value.get()) &&
            !dynamic_cast<const irs::codecs::DecodedFrame*>(value.get()));
  };
  if (const auto evicted = lru.EvictOldest(bytes, removed, keep, skip)) {
    BufferPool::EvictionProgress::Scope scope(
      BufferPool::Get().GetCacheProgress());
    scope.reclaimed = true;
    Resize(Occupancy() - evicted);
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
  if (const auto bytes = lru.Delete(key, removed)) {
    scope.emplace(BufferPool::Get().GetCacheProgress()).reclaimed = true;
    Resize(Occupancy() - bytes);
  }
}

void ObjectCache::Clear() {
  closed = true;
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
    Resize(0);
  }
  persistent.Clear();
}

size_t ObjectCache::GetEntryCount() const {
  const absl::MutexLock lock(mutex);
  return lru.Size();
}

void ObjectCache::Resize(idx_t bytes) {
  auto& total = GlobalObjectCache::Get().current_memory;
  const auto old = occupancy.exchange(bytes, std::memory_order_relaxed);
  if (bytes > old) {
    total.fetch_add(bytes - old);
  } else if (bytes < old) {
    total.fetch_sub(old - bytes);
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("Cannot create objects in a closed database"));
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
  const auto is_short =
    ProbeForm() && probe_left.load(std::memory_order_relaxed) != kProbeNotShort;
  return bytes && bytes <= room && target && !is_short &&
         target.cache->Occupancy() <= room - bytes;
}

bool GlobalObjectCache::HoldsTooMuch() const {
  return held_memory.load(std::memory_order_relaxed) >
         std::min(GetMaxMemory(),
                  BufferPool::Get().GetMaxMemory() / MEMORY_LIMIT_DIVISOR);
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
  if (const auto* payer = probe_decoded) {
    if (!ProbeForm() || payer->Estimate() <= GetMaxMemory()) {
      return 0;
    }
    const auto occupancy = static_cast<int64_t>(requester.cache->Occupancy());
    auto now = kProbeNotShort;
    if (probe_left.compare_exchange_strong(now, occupancy)) {
      now = occupancy;
      probe_budget = occupancy;
    }
    if (now <= 0) {
      return 0;
    }
    const auto wanted = std::min(target_bytes, static_cast<idx_t>(now));
    idx_t freed = 0;
    requester.cache->Evict(wanted, true, freed, 0, true);
    ++probe_calls;
    probe_taken += freed;
    probe_dry += freed < wanted;
    probe_left.fetch_sub(freed < wanted && ProbeForm() == 1
                           ? now
                           : static_cast<int64_t>(freed));
    return freed;
  }
  if (!GetCurrentMemory()) {
    return 0;
  }
  return Evict(requester.cache.get(), target_bytes);
}

idx_t GlobalObjectCache::Evict(ObjectCache* requester,
                               std::optional<idx_t> target_bytes) {
  idx_t freed = 0;
  const auto needed = [&] {
    return target_bytes ? freed < *target_bytes : Excess() != 0;
  };

  if (!needed()) {
    return 0;
  }
  absl::InlinedVector<ObjectCache*, 4> retry;
  if (requester && target_bytes &&
      !requester->Evict(target_bytes, false, freed)) {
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
               !cache->Evict(target_bytes, false, freed)) {
      retry.push_back(cache);
    }
  }
  for (auto* cache : retry) {
    if (!needed()) {
      break;
    }
    cache->Evict(target_bytes, true, freed);
  }
  return freed;
}

}  // namespace duckdb
