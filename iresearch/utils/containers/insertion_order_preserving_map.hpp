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

#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>

#include <cstddef>
#include <iterator>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/kept_hash.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

template<typename V, typename K = std::string>
class InsertionOrderPreservingMap {
 public:
  using key_type = K;
  using mapped_type = V;
  using value_type = std::pair<K, V>;
  using iterator = typename std::vector<value_type>::iterator;
  using const_iterator = typename std::vector<value_type>::const_iterator;

  auto begin(this auto& self) noexcept { return self._entries.begin(); }
  auto end(this auto& self) noexcept { return self._entries.end(); }
  auto rbegin(this auto& self) noexcept { return self._entries.rbegin(); }
  auto rend(this auto& self) noexcept { return self._entries.rend(); }

  size_t size() const noexcept { return _entries.size(); }
  bool empty() const noexcept { return _entries.empty(); }
  void reserve(size_t count) {
    _entries.reserve(count);
    _index.reserve(count);
  }
  void clear() noexcept {
    _entries.clear();
    _index.clear();
  }

  auto find(this auto& self, std::string_view key) {
    const auto slot = self._index.find(Probe{self._entries, key});
    return slot == self._index.end()
             ? self._entries.end()
             : self._entries.begin() + static_cast<ptrdiff_t>(slot->position);
  }
  bool contains(std::string_view key) const {
    return _index.contains(Probe{_entries, key});
  }
  auto& at(this auto& self, std::string_view key) {
    const auto entry = self.find(key);
    SDB_ENSURE(entry != self.end(), "there is no \"", key, "\"");
    return entry->second;
  }

  template<typename Key, typename... Args>
  std::pair<iterator, bool> try_emplace(Key&& key, Args&&... args) {
    const Probe probe{_entries, key};
    bool is_new = false;
    const auto slot = _index.lazy_emplace(probe, [&](const auto& construct) {
      is_new = true;
      construct(Slot{probe.hash, _entries.size()});
    });
    if (!is_new) {
      return {_entries.begin() + static_cast<ptrdiff_t>(slot->position), false};
    }
    absl::Cleanup rollback = [&] { _index.erase(slot); };
    _entries.emplace_back(std::piecewise_construct,
                          std::forward_as_tuple(std::forward<Key>(key)),
                          std::forward_as_tuple(std::forward<Args>(args)...));
    std::move(rollback).Cancel();
    return {std::prev(_entries.end()), true};
  }
  template<typename Key, typename Value>
  std::pair<iterator, bool> insert(Key&& key, Value&& value) {
    return try_emplace(std::forward<Key>(key), std::forward<Value>(value));
  }
  std::pair<iterator, bool> insert(value_type&& value) {
    return try_emplace(std::move(value.first), std::move(value.second));
  }
  template<typename Key, typename Value>
  std::pair<iterator, bool> insert_or_assign(Key&& key, Value&& value) {
    auto result =
      try_emplace(std::forward<Key>(key), std::forward<Value>(value));
    if (!result.second) {
      result.first->second = std::forward<Value>(value);
    }
    return result;
  }
  template<typename Key>
  V& operator[](Key&& key) {
    return try_emplace(std::forward<Key>(key)).first->second;
  }

  void erase(const_iterator entry) {
    EraseSlot(_index.find(Probe{_entries, entry->first}));
  }
  size_t erase(std::string_view key) {
    const auto slot = _index.find(Probe{_entries, key});
    if (slot == _index.end()) {
      return 0;
    }
    EraseSlot(slot);
    return 1;
  }

  bool operator==(const InsertionOrderPreservingMap& other) const {
    return _entries == other._entries;
  }

 private:
  struct Slot {
    size_t hash;
    mutable size_t position;
  };

  struct Probe {
    Probe(const std::vector<value_type>& entries, std::string_view key)
      : entries{entries}, key{key}, hash{absl::HashOf(key)} {}

    const std::vector<value_type>& entries;
    std::string_view key;
    size_t hash;
  };

  struct Equal {
    using is_transparent = void;

    bool operator()(const Slot& lhs, const Slot& rhs) const noexcept {
      return lhs.position == rhs.position;
    }
    bool operator()(const Slot& slot, const Probe& probe) const noexcept {
      return std::string_view{probe.entries[slot.position].first} == probe.key;
    }
  };

  using Index =
    irs::containers::FlatHashSet<Slot, irs::containers::KeptHash, Equal>;

  void EraseSlot(typename Index::iterator slot) {
    const auto position = slot->position;
    _index.erase(slot);
    for (const auto& other : _index) {
      if (other.position > position) {
        --other.position;
      }
    }
    _entries.erase(_entries.begin() + static_cast<ptrdiff_t>(position));
  }

  std::vector<value_type> _entries;
  Index _index;
};

}  // namespace duckdb
