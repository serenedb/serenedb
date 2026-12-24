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
#include <absl/synchronization/mutex.h>

#include <array>
#include <bitset>
#include <cstdint>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "connector/column_id.h"
#include "connector/constraint_keys.h"
#include "search/hot_keys.h"
#include "search/index_form.h"
#include "search/store_version.h"
#include "search/store_writes.h"
#include "search/table_keys.h"

namespace sdb::search {

[[noreturn]] void ThrowProposedTwice();

class ProposedKeys {
 public:
  static constexpr unsigned kShardBits = 6;
  static constexpr size_t kShards = size_t{1} << kShardBits;

  struct Shard {
    mutable absl::Mutex mutex;
    irs::containers::FlatHashSet<HashedKey, HashedKeyHash, HashedKeyEq> keys
      ABSL_GUARDED_BY(mutex);
    duckdb::StringHeap heap ABSL_GUARDED_BY(mutex);

    bool Insert(std::string_view key, size_t hash)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex);
  };

  static constexpr size_t ShardIndex(size_t hash) noexcept {
    return hash >> (64 - kShardBits);
  }

  Shard& At(size_t index) noexcept { return _shards[index]; }
  Shard& Of(size_t hash) noexcept { return At(ShardIndex(hash)); }
  bool Contains(const HashedKey& key) const;

 private:
  std::array<Shard, kShards> _shards;
};

class ConflictArbiter {
 public:
  struct Scratch {
    std::vector<connector::ConstraintKeyEncoder> encoders;
    std::vector<std::string_view> keys;
    std::vector<size_t> hashes;
    std::vector<std::pair<std::string_view, duckdb::idx_t>> rows;
    std::vector<std::string_view> sorted;
    std::vector<uint32_t> rest;
    std::vector<std::pair<duckdb::idx_t, KeyHolder>> holders;
    std::vector<uint16_t> by_shard;
  };

  ConflictArbiter(duckdb::ClientContext& context, const StoreWrites& w,
                  const StoreVersion& reader,
                  std::span<const irs::field_id> fields);

  duckdb::idx_t Admit(duckdb::DataChunk& chunk,
                      std::span<const connector::ColumnId> column_ids,
                      duckdb::SelectionVector& kept, Scratch& scratch);
  void Replace(
    duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
    absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)>
      replaced,
    Scratch& scratch);

  const ProposedKeys* Proposed(irs::field_id field) const;
  bool Probed(uint64_t id) const { return _probed.contains(id); }

 private:
  struct Arbiter {
    irs::field_id field = 0;
    ConstraintKey key;
    KeyProbe held;
    std::unique_ptr<ProposedKeys> proposed;
  };

  struct OwnRows {
    uint32_t index = 0;
    irs::doc_id_t docs = 0;
    const irs::DocumentMask* removed = nullptr;
    uint64_t generation = 0;
  };

  void Encode(duckdb::DataChunk& chunk,
              std::span<const connector::ColumnId> column_ids,
              Scratch& scratch) const;
  void ForEachHolder(
    Scratch& scratch, duckdb::idx_t count,
    absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)> visit)
    const;
  bool Propose(const Scratch& scratch,
               duckdb::idx_t row) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void ProposeByShard(
    Scratch& scratch, size_t arbiter,
    const std::bitset<STANDARD_VECTOR_SIZE>& skip, duckdb::idx_t count,
    absl::FunctionRef<void(duckdb::idx_t row, bool inserted)> proposed);

  duckdb::ClientContext& _context;
  const StoreWrites& _w;
  std::vector<Arbiter> _arbiters;
  irs::containers::FlatHashSet<uint64_t> _probed;
  std::optional<OwnRows> _own;
};

}  // namespace sdb::search
