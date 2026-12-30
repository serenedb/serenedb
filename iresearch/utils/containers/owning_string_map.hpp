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

#include <absl/cleanup/cleanup.h>

#include <cstring>
#include <map>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

//! The owning string map is equivalent to string_map_t, except that it owns its
//! keys. Without an allocator of its own it takes the memory of every key from
//! the arena of the caller, since threads can take turns in filling a map.
template<typename VALUE_TYPE,
         typename STRING_MAP_TYPE =
           irs::TrackedFlatHashMap<string_t, VALUE_TYPE, StringHash>>
class OwningStringMap {
 public:
  using size_type = typename STRING_MAP_TYPE::size_type;
  using key_type = typename STRING_MAP_TYPE::key_type;
  using mapped_type = typename STRING_MAP_TYPE::mapped_type;
  using value_type = typename STRING_MAP_TYPE::value_type;
  using iterator = typename STRING_MAP_TYPE::iterator;
  using const_iterator = typename STRING_MAP_TYPE::const_iterator;

 public:
  OwningStringMap() = default;
  explicit OwningStringMap(AllocatorBase& allocator) : allocator(&allocator) {}
  OwningStringMap(const OwningStringMap&) = delete;
  OwningStringMap& operator=(const OwningStringMap&) = delete;
  ~OwningStringMap() { Destroy(); }

  std::pair<iterator, bool> insert(
    value_type entry) {  // NOLINT: match std style
    return emplace(std::move(entry));
  }
  std::pair<iterator, bool> emplace(
    value_type&& entry) {  // NOLINT: match std style
    if (entry.first.IsInlined()) {
      return map.try_emplace(entry.first, std::move(entry.second));
    }
    if (const auto it = map.find(entry.first); it != map.end()) {
      return {it, false};
    }
    return Insert(*allocator, entry.first, std::move(entry.second));
  }
  size_type erase(const key_type& k) {  // NOLINT: match std style
    auto entry = map.find(k);
    if (entry == map.end()) {
      return 0;
    }
    string_t erase_string = entry->first;
    map.erase(entry);
    DestroyString(erase_string);
    return 1;
  }

  void clear() {  // NOLINT: match std style
    Destroy();
  }

  size_type size() const noexcept {  // NOLINT: match std style
    return map.size();
  }

  bool empty() const noexcept {  // NOLINT: match std style
    return map.empty();
  }
  iterator begin() noexcept {  // NOLINT: match std style
    return map.begin();
  }
  const_iterator begin() const noexcept {  // NOLINT: match std style
    return map.begin();
  }
  iterator end() noexcept {  // NOLINT: match std style
    return map.end();
  }
  const_iterator end() const noexcept {  // NOLINT: match std style
    return map.end();
  }
  iterator find(const key_type& k) {  // NOLINT: match std style
    return map.find(k);
  }
  const_iterator find(const key_type& k) const {  // NOLINT: match std style
    return map.find(k);
  }

  [[gnu::always_inline]] mapped_type& operator[](const key_type& key) {
    return GetOrCreate(key, *allocator);
  }

  template<typename KEYS>
  [[gnu::always_inline]] mapped_type& GetOrCreate(const key_type& key,
                                                  KEYS& keys) {
    if (key.IsInlined()) {
      return map.try_emplace(key).first->second;
    }
    const auto it = map.find(key);
    return it != map.end() ? it->second : Insert(keys, key).first->second;
  }

 private:
  static string_t CopyString(string_t input_str, AllocatorBase& keys) {
    D_ASSERT(!input_str.IsInlined());
    // if the string is not inlined we need to allocate space for it
    auto input_str_size = UnsafeNumericCast<uint32_t>(input_str.GetSize());
    auto string_memory = keys.AllocateData(input_str_size);
    // copy over the string
    memcpy(string_memory, input_str.GetData(), input_str_size);
    // now return the final string_t
    return string_t(char_ptr_cast(string_memory), input_str_size);
  }

  template<typename... Args>
  [[gnu::noinline]] std::pair<iterator, bool> Insert(AllocatorBase& keys,
                                                     const key_type& key,
                                                     Args&&... args) {
    const auto owned = CopyString(key, keys);
    absl::Cleanup release = [&] {
      keys.FreeData(data_ptr_cast(owned.GetDataWriteable()), owned.GetSize());
    };
    auto result = map.try_emplace(owned, std::forward<Args>(args)...);
    D_ASSERT(result.second);
    std::move(release).Cancel();
    return result;
  }

  void DestroyString(const string_t& str) const {
    if (!allocator || str.IsInlined()) {
      return;
    }
    allocator->FreeData(data_ptr_cast(str.GetDataWriteable()), str.GetSize());
  }

  void Destroy() {
    if (allocator) {
      for (const auto& str : map) {
        DestroyString(str.first);
      }
    }
    map.clear();
  }

 private:
  AllocatorBase* allocator = nullptr;
  STRING_MAP_TYPE map;
};

template<typename T>
using OrderedOwningStringMap = OwningStringMap<
  T, std::map<string_t, T, std::less<>,
              irs::TrackedAllocator<std::pair<const string_t, T>>>>;

}  // namespace duckdb
