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

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <span>

#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/common/types/vector_cache.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "pdqsort.h"

namespace duckdb {

template<typename KEY>
bool KeepSmallestKeys(std::vector<KEY>& keys, idx_t limit, bool may_repeat) {
  while (true) {
    if (keys.size() < limit) {
      if (may_repeat) {
        duckdb_pdqsort::pdqsort_branchless(keys.begin(), keys.end());
        keys.erase(std::ranges::unique(keys).begin(), keys.end());
      }
      return false;
    }
    const auto end = keys.begin() + NumericCast<int64_t>(limit);
    duckdb_pdqsort::nth_element_branchless(keys.begin(), end - 1, keys.end());
    if (!may_repeat) {
      break;
    }
    duckdb_pdqsort::pdqsort_branchless(keys.begin(), end);
    const auto distinct_end = std::ranges::unique(keys.begin(), end).begin();
    if (distinct_end == end) {
      break;
    }
    keys.erase(distinct_end, end);
  }
  keys.resize(limit);
  return true;
}

template<SortKeyType TYPE>
class FixedGroupSortKeys {
 public:
  using Key = SortKey<TYPE>;

  FixedGroupSortKeys(Allocator&, idx_t width_p)
    : width(width_p),
      targets(
        std::make_unique_for_overwrite<data_ptr_t[]>(STANDARD_VECTOR_SIZE)) {}

  void Encode(DataChunk& groups, std::span<const OrderModifiers> order,
              Key* keys) {
    const auto count = groups.size();
    for (idx_t i = 0; i < count; i++) {
      keys[i] = Key();
      targets[i] = data_ptr_cast(&keys[i].part0);
    }
    CreateSortKeyHelpers::CreateSortKey(groups, order, targets.get(), offsets);
    for (idx_t i = 0; i < count; i++) {
      keys[i].ByteSwap();
    }
  }

  const Key& Keep(const Key& key) { return key; }

  string_t Bytes(const Key& key) {
    for (idx_t i = 0; i < Key::PARTS; i++) {
      absl::big_endian::Store64(bytes + i * sizeof(uint64_t), (&key.part0)[i]);
    }
    return string_t(const_char_ptr_cast(bytes),
                    UnsafeNumericCast<uint32_t>(width));
  }

  Key FromBytes(string_t key_bytes) const {
    Key key = Key();
    data_ptr_t heap = nullptr;
    key.Construct(key_bytes, heap);
    return key;
  }

  void Compact(std::vector<Key>&, Key&) {}

 private:
  const idx_t width;
  std::unique_ptr<data_ptr_t[]> targets;
  std::vector<idx_t> offsets;
  data_t bytes[Key::INLINE_LENGTH];
};

struct StringGroupSortKey {
  bool operator<(const StringGroupSortKey& other) const {
    return key < other.key;
  }

  bool operator==(const StringGroupSortKey& other) const = default;

  string_t key;
};

struct StringGroupSortRowKey : StringGroupSortKey {
  data_ptr_t GetPayload() const { return row; }

  void SetPayload(const data_ptr_t& payload) { row = payload; }

  data_ptr_t row;
};

template<typename KEY>
class StringGroupSortKeys {
 public:
  using Key = KEY;

  StringGroupSortKeys(Allocator& allocator_p, idx_t)
    : allocator(allocator_p),
      cache(allocator, LogicalType::BLOB),
      encoded(cache),
      heap(std::make_unique<StringHeap>(allocator)) {}

  void Encode(DataChunk& groups, std::span<const OrderModifiers> order,
              Key* keys) {
    encoded.ResetFromCache(cache);
    CreateSortKeyHelpers::CreateSortKey(groups, order, encoded);
    idx_t i = 0;
    for (auto entry : encoded.Values<string_t>()) {
      keys[i] = Key();
      keys[i++].key = entry.GetValueUnsafe();
    }
  }

  Key Keep(const Key& key) {
    auto kept = key;
    kept.key = heap->CopyBlob(key.key);
    return kept;
  }

  string_t Bytes(const Key& key) { return key.key; }

  Key FromBytes(string_t key_bytes) const {
    auto key = Key();
    key.key = key_bytes;
    return key;
  }

  void Compact(std::span<Key> keys, Key& limit_key) {
    auto kept = std::make_unique<StringHeap>(allocator);
    for (auto& key : keys) {
      key.key = kept->CopyBlob(key.key);
    }
    limit_key.key = kept->CopyBlob(limit_key.key);
    heap = std::move(kept);
  }

 private:
  Allocator& allocator;
  VectorCache cache;
  Vector encoded;
  std::unique_ptr<StringHeap> heap;
};

template<template<typename> typename IMPL, typename BASE, SortKeyType TYPE,
         SortKeyType... TYPES, typename... ARGS>
std::unique_ptr<BASE> CreateForSortKeyWidth(idx_t width, ARGS&&... args) {
  if (width <= SortKey<TYPE>::INLINE_LENGTH) {
    return std::make_unique<IMPL<FixedGroupSortKeys<TYPE>>>(
      std::forward<ARGS>(args)...);
  }
  if constexpr (sizeof...(TYPES) == 0) {
    using STRING_KEY =
      std::conditional_t<SortKey<TYPE>::HAS_PAYLOAD, StringGroupSortRowKey,
                         StringGroupSortKey>;
    return std::make_unique<IMPL<StringGroupSortKeys<STRING_KEY>>>(
      std::forward<ARGS>(args)...);
  } else {
    return CreateForSortKeyWidth<IMPL, BASE, TYPES...>(
      width, std::forward<ARGS>(args)...);
  }
}

template<typename CODEC>
class GroupSortKeyBuffer {
 public:
  using Key = typename CODEC::Key;

  GroupSortKeyBuffer(Allocator& allocator, idx_t width, idx_t limit_p)
    : codec(allocator, width),
      encoded(std::make_unique_for_overwrite<Key[]>(STANDARD_VECTOR_SIZE)),
      limit(limit_p),
      next_compaction(limit_p) {}

  Key* Encode(DataChunk& groups, std::span<const OrderModifiers> order) {
    codec.Encode(groups, order, encoded.get());
    return encoded.get();
  }

  bool Add(const Key* keys_to_add, idx_t count) {
    bool compacted = false;
    for (idx_t i = 0; i < count; i++) {
      if (full && !(keys_to_add[i] < limit_key)) {
        continue;
      }
      keys.push_back(codec.Keep(keys_to_add[i]));
      if (keys.size() >= next_compaction) {
        Compact();
        compacted = true;
      }
    }
    if (keys.size() / 2 >= limit) {
      Compact();
      compacted = true;
    }
    return compacted && full;
  }

  void Compact() {
    if (KeepSmallestKeys(keys, limit, may_repeat)) {
      full = true;
      limit_key = keys.back();
    }
    codec.Compact(keys, limit_key);
    next_compaction = NextCompaction(limit, keys.size());
  }

  void Finish(const SortKeyBoundary& boundary) {
    std::string boundary_bytes;
    if (boundary.Get(boundary_bytes)) {
      const auto last = codec.FromBytes(string_t(boundary_bytes));
      std::erase_if(keys, [&](const Key& key) { return last < key; });
    }
    KeepSmallestKeys(keys, limit, may_repeat);
    duckdb_pdqsort::pdqsort_branchless(keys.begin(), keys.end());
    full = keys.size() == limit;
    if (full) {
      limit_key = keys.back();
    }
  }

  void Replace(std::vector<Key> sorted) {
    D_ASSERT(sorted.size() <= limit);
    keys = std::move(sorted);
    full = keys.size() == limit;
    if (full) {
      limit_key = keys.back();
    }
    codec.Compact(keys, limit_key);
    next_compaction = NextCompaction(limit, keys.size());
  }

  void Reset() {
    keys.clear();
    limit_key = Key();
    codec.Compact(keys, limit_key);
    full = false;
    next_compaction = limit;
  }

  void SetPayloads(const data_ptr_t* payloads) {
    for (idx_t i = 0; i < keys.size(); i++) {
      keys[i].SetPayload(payloads[i]);
    }
  }

  const std::vector<Key>& Keys() const { return keys; }
  void MayRepeat() { may_repeat = true; }
  bool Full() const { return full; }
  idx_t Limit() const { return limit; }
  string_t LimitBytes() { return codec.Bytes(limit_key); }

 private:
  static constexpr idx_t MINIMUM_COMPACTION_BATCH = 128;

  static idx_t NextCompaction(idx_t limit, idx_t kept) {
    const auto filled = std::max(limit, kept);
    return filled + std::min(std::max(filled, MINIMUM_COMPACTION_BATCH),
                             std::numeric_limits<idx_t>::max() - filled);
  }

  CODEC codec;
  std::unique_ptr<Key[]> encoded;
  std::vector<Key> keys;
  const idx_t limit;
  idx_t next_compaction;
  bool full = false;
  bool may_repeat = false;
  Key limit_key = Key();
};

}  // namespace duckdb
