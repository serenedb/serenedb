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
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstddef>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/top_n_rows.hpp"
#include "iresearch/planner/group_limit.hpp"

namespace irs {

KeyedRows PointersByKeys(std::span<const duckdb::LogicalType> key_types,
                         std::span<const duckdb::OrderModifiers> modifiers);

struct GroupBound {
  GroupBound(std::span<const duckdb::LogicalType> group_types,
             const duckdb::GroupLimit& group_limit);

  const std::vector<duckdb::column_t> columns;
  const size_t limit;
  const KeyedRows keys;
  duckdb::SortKeyBoundary boundary;
};

class GroupBoundFilter {
 public:
  GroupBoundFilter(duckdb::Allocator& allocator, const GroupBound& bound);

  size_t Select(duckdb::DataChunk& groups, duckdb::SelectionVector& sel);
  size_t Select(const duckdb::TupleDataCollection& groups, duckdb::Vector& rows,
                size_t count, duckdb::SelectionVector& sel);

 private:
  const GroupBound& _bound;
  duckdb::SortKeyBoundaryFilter _filter;
  duckdb::DataChunk _keys;
  duckdb::DataChunk _gathered;
};

class SelectedGroups {
 public:
  size_t AddTo(duckdb::GroupedAggregateHashTable& table,
               duckdb::DataChunk& groups, duckdb::DataChunk& payload,
               const std::vector<duckdb::idx_t>& filter,
               const duckdb::SelectionVector& sel, size_t count);
  size_t AddTo(duckdb::GroupedAggregateHashTable& table,
               duckdb::DataChunk& groups, duckdb::Vector& selected_hashes,
               duckdb::DataChunk& payload,
               const std::vector<duckdb::idx_t>& filter,
               const duckdb::SelectionVector& sel, size_t count);

 private:
  void Slice(const duckdb::DataChunk& groups, const duckdb::DataChunk& payload,
             const duckdb::SelectionVector& sel, size_t count);

  duckdb::DataChunk _groups;
  duckdb::DataChunk _payload;
};

class BoundedGroups {
 public:
  BoundedGroups(duckdb::Allocator& allocator, GroupBound& bound,
                std::span<const duckdb::LogicalType> group_types);

  bool AddTo(duckdb::GroupedAggregateHashTable& table,
             duckdb::DataChunk& groups, duckdb::DataChunk& payload,
             const std::vector<duckdb::idx_t>& filter);

 private:
  const GroupBound& _bound;
  GroupBoundFilter _filter;
  duckdb::SelectionVector _sel{STANDARD_VECTOR_SIZE};
  SelectedGroups _selected;
  duckdb::DataChunk _new_groups;
  duckdb::DataChunk _new_keys;
  TopNRows _top;
  size_t _table_groups = 0;
};

class FirstGroups {
 public:
  explicit FirstGroups(size_t limit) : _limit{limit} { Reset(); }

  size_t Select(std::span<const duckdb::hash_t> hashes,
                duckdb::SelectionVector& sel);
  void Reset();

 private:
  struct Slots {
    explicit Slots(size_t count)
      : mask{count - 1},
        hashes{std::make_unique<std::atomic<duckdb::hash_t>[]>(count)} {}

    std::atomic<duckdb::hash_t>& Find(duckdb::hash_t hash) const;
    bool Contains(duckdb::hash_t hash) const {
      return Find(hash).load(std::memory_order_relaxed) != 0;
    }

    const size_t mask;
    const std::unique_ptr<std::atomic<duckdb::hash_t>[]> hashes;
  };

  bool TakesAll(std::span<const duckdb::hash_t> hashes);
  const Slots& SlotsForOneMore() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  const size_t _limit;
  std::atomic<const Slots*> _slots;
  std::atomic<bool> _is_full;

  absl::Mutex _mutex;
  std::vector<std::unique_ptr<const Slots>> _grown ABSL_GUARDED_BY(_mutex);
  size_t _size ABSL_GUARDED_BY(_mutex);
};

class FirstGroupsOnly {
 public:
  explicit FirstGroupsOnly(FirstGroups& first) : _first{first} {}

  bool AddTo(duckdb::GroupedAggregateHashTable& table,
             duckdb::DataChunk& groups, duckdb::DataChunk& payload,
             const std::vector<duckdb::idx_t>& filter);

 private:
  FirstGroups& _first;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  duckdb::SelectionVector _sel{STANDARD_VECTOR_SIZE};
  SelectedGroups _selected;
};

std::vector<duckdb::data_ptr_t> SortedPointers(const KeyedRows& columns,
                                               TopNRows& top);

}  // namespace irs
