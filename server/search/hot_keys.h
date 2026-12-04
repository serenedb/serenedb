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
#include <absl/hash/hash.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <duckdb/common/types/string_type.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/tracked.hpp>
#include <string_view>

namespace sdb::search {

struct HashedKey {
  duckdb::string_t key;
  size_t hash = 0;
};

inline HashedKey MakeHashedKey(std::string_view key) {
  return {
    .key = duckdb::string_t{key},
    .hash = absl::HashOf(key),
  };
}

struct HashedKeyHash {
  size_t operator()(const HashedKey& key) const noexcept { return key.hash; }
};

struct HashedKeyEq {
  bool operator()(const HashedKey& lhs, const HashedKey& rhs) const noexcept {
    return lhs.hash == rhs.hash && lhs.key == rhs.key;
  }
};

// The constraint keys of the rows a transaction still buffers, which have no
// term dictionary yet, per key field.
class HotKeys {
 public:
  void Add(irs::field_id field, std::string_view key, irs::doc_id_t doc);
  void Clear() noexcept;

  // Visits the rows holding `key`, newest first, until `visit` returns false.
  void ForEach(irs::field_id field, std::string_view key,
               absl::FunctionRef<bool(irs::doc_id_t)> visit) const;

 private:
  struct FieldKey {
    irs::field_id field = 0;
    duckdb::string_t key;
    size_t hash = 0;
  };

  struct FieldKeyHash {
    size_t operator()(const FieldKey& key) const noexcept { return key.hash; }
  };

  struct FieldKeyEq {
    bool operator()(const FieldKey& lhs, const FieldKey& rhs) const noexcept {
      return lhs.hash == rhs.hash && lhs.field == rhs.field &&
             lhs.key == rhs.key;
    }
  };

  struct FieldDoc {
    irs::field_id field = 0;
    irs::doc_id_t doc = 0;

    bool operator==(const FieldDoc&) const = default;
  };

  struct FieldDocHash {
    size_t operator()(const FieldDoc& key) const noexcept {
      return absl::HashOf(key.field, key.doc);
    }
  };

  static FieldKey MakeFieldKey(irs::field_id field, std::string_view key) {
    return {
      .field = field,
      .key = duckdb::string_t{key},
      .hash = absl::HashOf(field, key),
    };
  }

  using Newest = irs::containers::TrackedFlatHashMap<FieldKey, irs::doc_id_t,
                                                     FieldKeyHash, FieldKeyEq>;
  using Previous =
    irs::containers::TrackedFlatHashMap<FieldDoc, irs::doc_id_t, FieldDocHash>;

  mutable absl::Mutex _mutex;
  irs::LocalBudget _budget;
  irs::MemoryArena _arena ABSL_GUARDED_BY(_mutex){_budget};
  Newest _newest ABSL_GUARDED_BY(_mutex){irs::TrackedAllocator<>{_budget}};
  Previous _previous ABSL_GUARDED_BY(_mutex){irs::TrackedAllocator<>{_budget}};
};

}  // namespace sdb::search
