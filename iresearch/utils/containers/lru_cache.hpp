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
    bool goes_first;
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

  static Entries Prepare(Key key, std::shared_ptr<Val> value, idx_t weight,
                         bool goes_first = false) {
    Entries pending;
    pending.emplace_front(std::move(key), std::move(value), weight, goes_first);
    return pending;
  }

  idx_t Put(Entries& pending) {
    D_ASSERT(pending.size() == 1);
    auto& incoming = pending.front();
    const auto place = incoming.goes_first ? lru.end() : lru.begin();
    const auto [it, inserted] =
      entries.try_emplace(incoming.key, pending.begin());
    if (incoming.goes_first) {
      first_weight += incoming.weight;
    }
    if (inserted) {
      lru.splice(place, pending);
      return 0;
    }
    auto& entry = *it->second;
    D_ASSERT(entry.goes_first == incoming.goes_first);
    entry.value.swap(incoming.value);
    std::swap(entry.weight, incoming.weight);
    lru.splice(place, lru, it->second);
    return Forget(incoming);
  }

  idx_t Delete(const KeyView& key, Entries& removed) {
    const auto it = entries.find(key);
    if (it == entries.end()) {
      return 0;
    }
    removed.splice(removed.end(), lru, it->second);
    entries.erase(it);
    return Forget(removed.back());
  }

  idx_t EvictOldest(idx_t weight, Entries& removed, size_t keep = 0,
                    bool skip_used = false, bool only_first = false) {
    idx_t freed = 0;
    auto next = lru.end();
    while (next != lru.begin() && lru.size() > keep && freed < weight) {
      const auto oldest = std::prev(next);
      if (only_first && !oldest->goes_first) {
        break;
      }
      if (skip_used && oldest->value.use_count() > 1) {
        next = oldest;
        continue;
      }
      if (!oldest->goes_first &&
          oldest->looked_up.exchange(false, std::memory_order_relaxed)) {
        lru.splice(std::next(lru.begin(), keep), lru, oldest);
        continue;
      }
      entries.erase(oldest->key);
      removed.splice(removed.end(), lru, oldest);
      freed += Forget(removed.back());
    }
    return freed;
  }

  void Clear(Entries& removed) {
    entries.clear();
    removed.splice(removed.end(), lru);
    first_weight = 0;
  }

  size_t Size() const { return entries.size(); }
  idx_t FirstWeight() const { return first_weight; }

 private:
  idx_t Forget(const Entry& entry) {
    if (entry.goes_first) {
      first_weight -= entry.weight;
    }
    return entry.weight;
  }

  Entries lru;
  irs::containers::FlatHashMap<KeyView, typename Entries::iterator> entries;
  idx_t first_weight = 0;
};

}  // namespace duckdb
