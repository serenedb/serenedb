////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <functional>
#include <mutex>
#include <utility>

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/singleton.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

// Generic class representing globally-stored correspondence
// between object of KeyType and EntryType
template<typename KeyType, typename EntryType, typename RegisterType,
         typename Hash = absl::Hash<KeyType>, typename Pred = std::equal_to<>>
class GenericRegister : public Singleton<RegisterType> {
 public:
  using key_type = KeyType;
  using entry_type = EntryType;
  using hash_type = Hash;
  using pred_type = Pred;
  using visitor_t = std::function<bool(const key_type& key)>;

  virtual ~GenericRegister() = default;

  // @return the entry registered under the key and inf an insertion took place
  std::pair<entry_type, bool> set(const key_type& key,
                                  const entry_type& entry) {
    std::lock_guard lock(_mutex);
    auto itr = _reg_map.emplace(key, entry);
    return std::make_pair(itr.first->second, itr.second);
  }

  entry_type get(const key_type& key) const {
    const entry_type* entry = lookup(key);

    if (entry) {
      return *entry;
    }

    SDB_ERROR(IRESEARCH, "key not found");

    return entry_type{};
  }

  bool visit(const visitor_t& visitor) {
    std::lock_guard lock(_mutex);

    for (auto& entry : _reg_map) {
      if (!visitor(entry.first)) {
        return false;
      }
    }

    return true;
  }

 protected:
  using protected_visitor_t =
    std::function<bool(const key_type& key, const entry_type& value)>;

  virtual const entry_type* lookup(const key_type& key) const {
    std::lock_guard lock(_mutex);
    auto it = _reg_map.find(key);
    return _reg_map.end() == it ? nullptr : &it->second;
  }

  bool visit(const protected_visitor_t& visitor) {
    std::lock_guard lock(_mutex);

    for (auto& entry : _reg_map) {
      if (!visitor(entry.first, entry.second)) {
        return false;
      }
    }

    return true;
  }

 private:
  mutable absl::Mutex _mutex{absl::kConstInit};
  irs::containers::NodeHashMap<
    key_type, entry_type, hash_type, pred_type,
    TrackedAllocator<std::pair<const key_type, entry_type>>>
    _reg_map{GlobalAccount()};
};

// A generic_registrar capable of storing an associated tag for each entry
template<typename KeyType, typename EntryType, typename TagType,
         typename RegisterType, typename Hash = absl::Hash<KeyType>,
         typename Pred = std::equal_to<>>
class TaggedGenericRegister
  : public GenericRegister<KeyType, EntryType, RegisterType, Hash, Pred> {
 public:
  using tag_type = TagType;

  using parent_type =
    GenericRegister<KeyType, EntryType, RegisterType, Hash, Pred>;
  using entry_type = typename parent_type::entry_type;
  using hash_type = typename parent_type::hash_type;
  using key_type = typename parent_type::key_type;
  using pred_type = typename parent_type::pred_type;

  // @return the entry registered under the key and if an insertion took place
  std::pair<entry_type, bool> set(const key_type& key, const entry_type& entry,
                                  const tag_type* tag = nullptr) {
    auto itr = parent_type::set(key, entry);

    if (tag && itr.second) {
      std::lock_guard lock(_mutex);
      _tag_map.emplace(key, *tag);
    }

    return itr;
  }

  const tag_type* tag(const key_type& key) const {
    std::lock_guard lock(_mutex);
    auto itr = _tag_map.find(key);

    return itr == _tag_map.end() ? nullptr : &itr->second;
  }

 private:
  mutable absl::Mutex _mutex{absl::kConstInit};
  irs::containers::NodeHashMap<
    key_type, tag_type, hash_type, pred_type,
    TrackedAllocator<std::pair<const key_type, tag_type>>>
    _tag_map{GlobalAccount()};
};

}  // namespace irs
