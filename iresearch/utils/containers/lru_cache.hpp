////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <atomic>
#include <iterator>
#include <list>
#include <memory>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

template<typename Key, typename Val, typename KeyView = Key>
class SharedLruCache final {
  struct Entry {
    Key key;
    std::shared_ptr<Val> value;
    idx_t weight;
    std::atomic<bool> looked_up{false};
  };

 public:
  using Entries = std::list<Entry>;

  SharedLruCache() = default;
  SharedLruCache(const SharedLruCache&) = delete;
  SharedLruCache& operator=(const SharedLruCache&) = delete;

  std::shared_ptr<Val> Get(const KeyView& key) const {
    const auto it = entries.find(key);
    if (it == entries.end()) {
      return nullptr;
    }
    auto& entry = *it->second;
    if (!entry.looked_up.load(std::memory_order_relaxed)) {
      entry.looked_up.store(true, std::memory_order_relaxed);
    }
    return entry.value;
  }

  bool Grow(const KeyView& key, const Val& value, idx_t weight) {
    const auto it = entries.find(key);
    if (it == entries.end() || it->second->value.get() != &value) {
      return false;
    }
    std::atomic_ref(it->second->weight)
      .fetch_add(weight, std::memory_order_relaxed);
    return true;
  }

  static Entries Prepare(Key key, std::shared_ptr<Val> value, idx_t weight) {
    Entries pending;
    pending.emplace_front(std::move(key), std::move(value), weight);
    return pending;
  }

  idx_t Put(Entries& pending) {
    D_ASSERT(pending.size() == 1);
    auto& incoming = pending.front();
    const auto [it, inserted] =
      entries.try_emplace(incoming.key, pending.begin());
    if (inserted) {
      lru.splice(lru.begin(), pending);
      return 0;
    }
    auto& entry = *it->second;
    entry.value.swap(incoming.value);
    std::swap(entry.weight, incoming.weight);
    lru.splice(lru.begin(), lru, it->second);
    return incoming.weight;
  }

  idx_t Delete(const KeyView& key, Entries& removed) {
    const auto it = entries.find(key);
    if (it == entries.end()) {
      return 0;
    }
    removed.splice(removed.end(), lru, it->second);
    entries.erase(it);
    return removed.back().weight;
  }

  idx_t EvictOldest(idx_t weight, Entries& removed, size_t keep = 0,
                    bool skip_used = false) {
    idx_t freed = 0;
    auto next = lru.end();
    while (next != lru.begin() && lru.size() > keep && freed < weight) {
      const auto oldest = std::prev(next);
      if (skip_used && oldest->value.use_count() > 1) {
        next = oldest;
        continue;
      }
      if (oldest->looked_up.exchange(false, std::memory_order_relaxed)) {
        lru.splice(std::next(lru.begin(), keep), lru, oldest);
        continue;
      }
      freed += oldest->weight;
      entries.erase(oldest->key);
      removed.splice(removed.end(), lru, oldest);
    }
    return freed;
  }

  void Clear(Entries& removed) {
    entries.clear();
    removed.splice(removed.end(), lru);
  }

  size_t Size() const { return entries.size(); }

 private:
  Entries lru;
  irs::containers::FlatHashMap<KeyView, typename Entries::iterator> entries;
};

}  // namespace duckdb
