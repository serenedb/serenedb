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

#include "iresearch/io/cache/shared_object_cache.hpp"

#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/io/buffer/pool_reservation.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace duckdb {

struct SharedObjectCache::Slot {
  std::weak_ptr<ObjectCacheEntry> value;
  idx_t reserved = 0;
  //! True while one thread runs `build` for this slot; other threads Await on
  //! it.
  bool building = false;
  //! Threads blocked in Await on this slot; an erase would invalidate their
  //! slot pointer.
  idx_t waiters = 0;
};

struct SharedObjectCache::Registry {
  absl::Mutex lock;
  irs::containers::NodeHashMap<object_cache::Key, Slot, object_cache::KeyHash,
                               object_cache::KeyEqual>
    slots;
};

//! Deleter of an interned entry: destroys the payload, releases its buffer pool
//! reservation, and drops the registry slot unless it is still in use by a
//! rebuild or its waiters.
struct SharedObjectCache::Deleter {
  std::shared_ptr<Registry> registry;
  object_cache::Key key;
  BufferPoolReservation reservation;

  void operator()(ObjectCacheEntry* entry) {
    delete entry;
    reservation = {};
    const absl::MutexLock guard(&registry->lock);
    auto it = registry->slots.find(key);
    if (it != registry->slots.end() && it->second.value.expired() &&
        !it->second.building && it->second.waiters == 0) {
      registry->slots.erase(it);
    }
  }
};

SharedObjectCache::SharedObjectCache()
  : registry(std::make_shared<Registry>()) {}

//! Wait until the key is either live (return it) or unclaimed (mark it
//! building, return nullptr). A waiter's slot pointer stays valid across Await:
//! the map is node-based, and a slot with building == true or waiters > 0 is
//! never erased.
std::shared_ptr<ObjectCacheEntry> SharedObjectCache::ClaimSlot(
  object_cache::KeyView lookup) {
  const absl::MutexLock guard(&registry->lock);
  auto* slot =
    &registry->slots.try_emplace(object_cache::Key{lookup}).first->second;
  while (true) {
    if (auto live = slot->value.lock()) {
      return live;
    }
    if (!slot->building) {
      slot->building = true;
      return nullptr;
    }
    slot->waiters++;
    TaskScheduler::Await(registry->lock, [&] { return !slot->building; });
    slot->waiters--;
  }
}

std::shared_ptr<ObjectCacheEntry> SharedObjectCache::GetOrBuildInternal(
  object_cache::KeyView lookup,
  absl::FunctionRef<std::unique_ptr<ObjectCacheEntry>()> build) {
  if (auto live = GetInternal(lookup)) {
    return live;
  }
  if (auto live = ClaimSlot(lookup)) {
    return live;
  }

  try {
    auto built = build();
    if (!built) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("SharedObjectCache: build returned no entry for key \"",
                lookup.second, "\""));
    }
    const idx_t size = built->GetEstimatedCacheMemory();
    Deleter deleter{registry,
                    object_cache::Key{lookup},
                    {BufferAllocator::Get().Budget(), MemoryTag::OBJECT_CACHE}};
    deleter.reservation.Resize(size);
    std::shared_ptr<ObjectCacheEntry> value(built.release(),
                                            std::move(deleter));
    const absl::MutexLock guard(&registry->lock);
    auto it = registry->slots.find(lookup);
    D_ASSERT(it != registry->slots.end());
    it->second.value = value;
    it->second.reserved = size;
    it->second.building = false;
    return value;
  } catch (...) {
    // Hand the key over to the next waiter, or drop the slot if nobody wants
    // it.
    const absl::MutexLock guard(&registry->lock);
    auto it = registry->slots.find(lookup);
    D_ASSERT(it != registry->slots.end());
    it->second.building = false;
    if (it->second.waiters == 0 && it->second.value.expired()) {
      registry->slots.erase(it);
    }
    throw;
  }
}

std::shared_ptr<ObjectCacheEntry> SharedObjectCache::GetInternal(
  object_cache::KeyView lookup) {
  const absl::ReaderMutexLock guard(&registry->lock);
  auto it = registry->slots.find(lookup);
  if (it == registry->slots.end()) {
    return nullptr;
  }
  return it->second.value.lock();
}

idx_t SharedObjectCache::GetEntryCount() const {
  const absl::ReaderMutexLock guard(&registry->lock);
  idx_t count = 0;
  for (auto& slot : registry->slots) {
    count += slot.second.value.expired() ? 0 : 1;
  }
  return count;
}

idx_t SharedObjectCache::GetMemoryUsage() const {
  const absl::ReaderMutexLock guard(&registry->lock);
  idx_t reserved = 0;
  for (auto& slot : registry->slots) {
    if (!slot.second.value.expired()) {
      reserved += slot.second.reserved;
    }
  }
  return reserved;
}

}  // namespace duckdb
