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

#include <array>
#include <atomic>
#include <iterator>
#include <list>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <utility>

#include "iresearch/utils/containers/cache_rank.hpp"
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
    CacheRank rank;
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
                         CacheRank rank = CacheRank::Object) {
    Entries pending;
    pending.emplace_front(std::move(key), std::move(value), weight, rank);
    return pending;
  }

  idx_t Put(Entries& pending) {
    D_ASSERT(pending.size() == 1);
    auto& incoming = pending.front();
    const auto place =
      incoming.rank == CacheRank::DerivedData ? lru.end() : lru.begin();
    const auto [it, inserted] =
      entries.try_emplace(incoming.key, pending.begin());
    weights[std::to_underlying(incoming.rank)] += incoming.weight;
    if (inserted) {
      lru.splice(place, pending);
      return 0;
    }
    auto& entry = *it->second;
    D_ASSERT(entry.rank == incoming.rank);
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
                    bool skip_used = false,
                    CacheRank down_to = CacheRank::Object) {
    idx_t freed = 0;
    auto next = lru.end();
    while (next != lru.begin() && lru.size() > keep && freed < weight) {
      const auto oldest = std::prev(next);
      if (down_to == CacheRank::DerivedData && oldest->rank != down_to) {
        break;
      }
      if (oldest->rank < down_to ||
          (skip_used && oldest->value.use_count() > 1)) {
        next = oldest;
        continue;
      }
      if (oldest->rank != CacheRank::DerivedData &&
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
    weights = {};
  }

  size_t Size() const { return entries.size(); }
  idx_t Weight(CacheRank rank) const {
    return weights[std::to_underlying(rank)];
  }

 private:
  idx_t Forget(const Entry& entry) {
    weights[std::to_underlying(entry.rank)] -= entry.weight;
    return entry.weight;
  }

  Entries lru;
  irs::containers::FlatHashMap<KeyView, typename Entries::iterator> entries;
  std::array<idx_t, magic_enum::enum_count<CacheRank>()> weights{};
};

}  // namespace duckdb
