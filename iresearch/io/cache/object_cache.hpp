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

#pragma once

#include <absl/base/no_destructor.h>
#include <absl/functional/function_ref.h>
#include <absl/hash/hash.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <concepts>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/cache_rank.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_id.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class ObjectCache;
struct SessionMemory;

namespace object_cache {

using Key = std::pair<irs::TypeInfo::type_id, std::string>;
using KeyView = std::pair<irs::TypeInfo::type_id, std::string_view>;

struct KeyHash {
  using is_transparent = void;

  size_t operator()(KeyView key) const noexcept { return absl::HashOf(key); }
};

struct KeyEqual {
  using is_transparent = void;

  bool operator()(KeyView lhs, KeyView rhs) const noexcept {
    return lhs == rhs;
  }
};

}  // namespace object_cache

class ObjectCacheEntry {
  friend class ObjectCache;

 public:
  virtual ~ObjectCacheEntry();
  virtual idx_t GetEstimatedCacheMemory() const = 0;

 private:
  virtual idx_t UnaccountedMemory() const { return GetEstimatedCacheMemory(); }
  virtual CacheRank Rank() const { return CacheRank::Object; }
  SharedBudget::Failure TryReserve();
  std::atomic<idx_t> reserved{0};
};

class GlobalObjectCache final {
  friend class absl::NoDestructor<GlobalObjectCache>;
  friend class ObjectCache;

 public:
  class Handle;
  class Scope final {
    friend class Handle;

   public:
    Scope();
    ~Scope();
    Scope(const Scope&) = delete;
    Scope& operator=(const Scope&) = delete;

    void Close();

   private:
    std::shared_ptr<ObjectCache> cache;
  };

  class Handle {
    friend class GlobalObjectCache;

   public:
    Handle() = default;
    explicit Handle(const Scope& scope) : cache(scope.cache) {}

    explicit operator bool() const { return cache != nullptr; }
    friend bool operator==(const Handle&, const Handle&) = default;

   private:
    std::shared_ptr<ObjectCache> cache;
  };

  static GlobalObjectCache& Get();

  template<typename T>
  std::shared_ptr<T> Get(const Handle& target, std::string_view key = {}) {
    if constexpr (std::derived_from<T, ObjectCacheEntry>) {
      return downCast<T>(GetObject(target, {irs::Type<T>::id(), key}));
    } else {
      return std::static_pointer_cast<T>(
        GetPersistent(target, {irs::Type<T>::id(), key}));
    }
  }

  template<typename T, typename... Args>
    requires(!std::derived_from<T, ObjectCacheEntry>)
  std::shared_ptr<T> GetOrCreate(const Handle& target,
                                 std::string_view key = {}, Args&&... args) {
    return std::static_pointer_cast<T>(GetOrCreatePersistent(
      target, {irs::Type<T>::id(), key}, [&]() -> std::shared_ptr<void> {
        return std::make_shared<T>(std::forward<Args>(args)...);
      }));
  }

  template<std::derived_from<ObjectCacheEntry> T>
  void Put(const Handle& target, std::string key, std::shared_ptr<T> value) {
    PutObject(target, {irs::Type<T>::id(), std::move(key)}, std::move(value));
  }

  template<std::derived_from<ObjectCacheEntry> T>
  void Delete(const Handle& target, std::string_view key) {
    DeleteObject(target, {irs::Type<T>::id(), key});
  }

  bool CanAdmit(const Handle& target, idx_t bytes, bool scan = false) const;

  bool HasRoom(idx_t bytes) const;
  void Hold(idx_t& holders, idx_t bytes, SessionMemory& session);
  void Release(idx_t& holders, idx_t bytes, SessionMemory& session);
  bool HoldsTooMuch(const SessionMemory& session) const;

  idx_t EvictToReduceMemory(idx_t target_bytes, const Handle& requester = {});
  idx_t EvictDecodedData(idx_t target_bytes, idx_t keep_bytes,
                         const Handle& requester = {});
  size_t GetEntryCount(const Handle& target) const;

  static constexpr idx_t DEFAULT_MAX_MEMORY = 8ULL * 1024 * 1024 * 1024;
  static constexpr idx_t MIN_AUTOMATIC_MAX_MEMORY = 256ULL * 1024 * 1024;
  static constexpr idx_t MEMORY_LIMIT_DIVISOR = 4;
  static idx_t DefaultMaxMemory(idx_t maximum_memory) {
    if (maximum_memory == DConstants::INVALID_INDEX) {
      return DEFAULT_MAX_MEMORY;
    }
    return std::max<idx_t>(MIN_AUTOMATIC_MAX_MEMORY,
                           maximum_memory / MEMORY_LIMIT_DIVISOR);
  }

  idx_t GetMaxMemory() const { return max_memory.load(); }
  idx_t GetCurrentMemory() const {
    return object_memory.load() + decoded_memory.load();
  }
  void AddReadTexts(idx_t bytes) noexcept {
    read_texts.fetch_add(bytes, std::memory_order_relaxed);
  }
  void DropReadTexts(idx_t bytes) noexcept {
    read_texts.fetch_sub(bytes, std::memory_order_relaxed);
  }
  bool ReadTextsFit() const noexcept {
    return read_texts.load(std::memory_order_relaxed) <= GetMaxMemory();
  }
  std::optional<idx_t> ExplicitMaxMemory() const;
  void SetMaxMemory(idx_t max_memory);
  void SetMaxMemory(std::optional<idx_t> max_memory);
  void SetAutomaticMaxMemory(idx_t maximum_memory);
  void FollowMemoryLimit(idx_t maximum_memory);

 private:
  enum class LimitMode : uint8_t {
    Explicit,
    Automatic,
    Follow,
  };

  GlobalObjectCache();
  void UpdateMaxMemory(idx_t bytes, LimitMode mode);
  std::shared_ptr<ObjectCache> Register();
  void Unregister(const std::shared_ptr<ObjectCache>& cache);
  std::shared_ptr<void> GetPersistent(const Handle& target,
                                      object_cache::KeyView key);
  std::shared_ptr<void> GetOrCreatePersistent(
    const Handle& target, object_cache::KeyView key,
    absl::FunctionRef<std::shared_ptr<void>()> create);
  std::shared_ptr<ObjectCacheEntry> GetObject(const Handle& target,
                                              object_cache::KeyView key);
  void PutObject(const Handle& target, object_cache::Key key,
                 std::shared_ptr<ObjectCacheEntry> value);
  void DeleteObject(const Handle& target, object_cache::KeyView key);
  idx_t ShareOfMemory() const;
  idx_t Excess() const;
  idx_t Evict(ObjectCache* requester, std::optional<idx_t> target_bytes,
              CacheRank down_to = CacheRank::Object);

  using Caches = std::vector<std::shared_ptr<ObjectCache>>;
  mutable absl::Mutex mutex;
  Caches caches;
  std::shared_ptr<const Caches> snapshot;
  size_t next = 0;
  bool explicit_max_memory = false;
  std::atomic<idx_t> max_memory;
  std::atomic<idx_t> object_memory{0};
  std::atomic<idx_t> decoded_memory{0};
  std::atomic<idx_t> held_memory{0};
  std::atomic<idx_t> read_texts{0};
};

}  // namespace duckdb
