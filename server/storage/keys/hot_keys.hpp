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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/hash/stable_hash.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <span>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/kept_hash.hpp"
#include "iresearch/utils/containers/tracked.hpp"

namespace sdb::search {

struct HashedKey {
  using absl_container_hash = irs::containers::KeptHash;

  HashedKey() noexcept = default;
  explicit HashedKey(const duckdb::string_t& key) noexcept
    : HashedKey{key, absl::StableHash(key)} {}
  HashedKey(const duckdb::string_t& key, uint64_t hash) noexcept
    : key{key}, hash{hash} {}

  bool operator==(const HashedKey& other) const noexcept {
    return hash == other.hash && key == other.key;
  }

  // A table finds out that a key is new before the key's bytes are copied
  mutable duckdb::string_t key;
  uint64_t hash = 0;
};

struct KeyedRow {
  irs::field_id field = 0;
  duckdb::string_t key;
  irs::doc_id_t doc = 0;
};

// The constraint keys of the rows a transaction still buffers, which have no
// term dictionary yet, per key field.
class HotKeys {
 public:
  void Add(std::span<const KeyedRow> rows);
  void Clear() noexcept;

  // Visits the rows holding `key`, newest first, until `visit` returns false.
  void ForEach(irs::field_id field, const HashedKey& key,
               absl::FunctionRef<bool(irs::doc_id_t)> visit) const;

 private:
  struct Field {
    irs::TrackedFlatHashMap<HashedKey, irs::doc_id_t> newest;
    irs::TrackedFlatHashMap<irs::doc_id_t, irs::doc_id_t> previous;
  };

  mutable absl::Mutex _mutex;
  irs::containers::FlatHashMap<irs::field_id, Field> _fields
    ABSL_GUARDED_BY(_mutex);
  duckdb::StringHeap _keys ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::search
