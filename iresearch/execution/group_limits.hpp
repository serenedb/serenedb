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

#include <absl/base/optimization.h>
#include <absl/base/thread_annotations.h>
#include <absl/container/btree_map.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/known_rows.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/top_n_rows.hpp"
#include "iresearch/planner/group_limit.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace irs {

KeyedRows PointersByKeys(std::span<const duckdb::LogicalType> key_types,
                         std::span<const duckdb::OrderModifiers> modifiers);
std::vector<duckdb::data_ptr_t> SortedPointers(const KeyedRows& columns,
                                               TopNRows& top);

class SharedGroups {
 public:
  SharedGroups(duckdb::Allocator& allocator, size_t most, size_t threads);

 private:
  friend class GroupCounter;
  friend class FirstGroups;

  enum class Answer : uint8_t {
    Added,
    Known,
    Refused,
  };

  using Slot = std::atomic<uint16_t>;

  static constexpr uint16_t kFree = 0;
  static constexpr uint16_t kRefused = 2;

  static uint16_t TagOf(duckdb::hash_t hash) {
    return static_cast<uint16_t>((hash >> 48) | 1);
  }
  static bool IsGroup(uint16_t held) { return (held & 1) != 0; }

  bool IsOpen() const { return _size.load() < _most; }
  Answer Add(duckdb::hash_t hash, bool is_open);
  template<bool MostlyNew>
  void AddAll(size_t count, const auto& hash_of, const auto& use);
  size_t AddAndSelect(std::span<const duckdb::hash_t> hashes,
                     duckdb::SelectionVector& sel);
  size_t SelectKnown(std::span<const duckdb::hash_t> hashes,
                     duckdb::SelectionVector& sel) const;

  const size_t _most;
  const size_t _mask;
  duckdb::AllocatedData _data;
  Slot* const _slots;
  ABSL_CACHELINE_ALIGNED std::atomic<size_t> _size{0};
  std::atomic<size_t> _threads_adding{0};
};

class KnownGroups {
 public:
  KnownGroups(duckdb::Allocator& allocator, size_t first_most, size_t threads)
    : _allocator{allocator}, _first_most{first_most}, _threads{threads} {}

  SharedGroups& Set(size_t i);
  void Reset(size_t threads);

 private:
  duckdb::Allocator& _allocator;
  const size_t _first_most;
  absl::Mutex _mutex;
  size_t _threads ABSL_GUARDED_BY(_mutex);
  std::vector<std::unique_ptr<SharedGroups>> _sets ABSL_GUARDED_BY(_mutex);
};

class GroupCounter {
 public:
  explicit GroupCounter(KnownGroups& known) : _known{known} {}

  void MarkNew(std::span<const duckdb::hash_t> hashes,
               std::span<uint8_t> is_new);

 private:
  SharedGroups& Set(size_t i);

  KnownGroups& _known;
  std::vector<SharedGroups*> _sets;
  std::vector<size_t> _refused;
};

class KnownRanges {
 public:
  bool Take(const std::string& first, const std::string& end);
  void Reset();

 private:
  absl::Mutex _mutex;
  absl::btree_map<std::string, std::string> _first_by_end
    ABSL_GUARDED_BY(_mutex);
};

using GroupStatistics =
  std::span<const std::unique_ptr<duckdb::BaseStatistics>>;

class GroupBound {
 public:
  GroupBound(duckdb::Allocator& allocator,
             std::span<const duckdb::LogicalType> group_types,
             GroupStatistics group_stats,
             const duckdb::GroupLimit& group_limit, size_t threads);

  bool Contains(const std::string& key) const;
  bool HasEnoughGroups() const {
    return _groups.load(std::memory_order_relaxed) >= 2 * limit;
  }
  void AddGroups(size_t count);
  void Reset(size_t threads);

  const std::vector<duckdb::column_t> columns;
  const size_t limit;
  const KeyedRows keys;
  duckdb::SortKeyBoundary boundary;
  KnownRanges ranges;
  KnownRows rows_in_ranges;
  KnownGroups known_groups;
  KnownRows rows_by_hash;

 private:
  ABSL_CACHELINE_ALIGNED std::atomic<size_t> _groups{0};
};

class GroupBoundFilter {
 public:
  GroupBoundFilter(duckdb::Allocator& allocator, const GroupBound& bound);

  size_t Select(duckdb::DataChunk& groups, duckdb::SelectionVector& sel);
  size_t Select(const duckdb::TupleDataCollection& groups, duckdb::Vector& rows,
                size_t count, duckdb::SelectionVector& sel);
  void Keep(const duckdb::TupleDataCollection& groups,
            std::vector<duckdb::data_ptr_t>& rows);
  bool KeepsMost(const duckdb::GroupedAggregateHashTable& table);
  std::vector<duckdb::data_ptr_t> RowsOf(
    duckdb::GroupedAggregateHashTable& table);

 private:
  duckdb::Allocator& _allocator;
  const GroupBound& _bound;
  duckdb::SortKeyBoundaryFilter _filter;
  duckdb::DataChunk _keys;
  duckdb::DataChunk _gathered;
};

std::vector<duckdb::data_ptr_t> FirstRows(
  duckdb::Allocator& allocator, const GroupBound& bound,
  const duckdb::TupleDataCollection& groups,
  std::span<duckdb::data_ptr_t> rows);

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
                std::span<const duckdb::LogicalType> group_types,
                size_t threads);

  bool AddTo(duckdb::GroupedAggregateHashTable& table,
             duckdb::DataChunk& groups, duckdb::DataChunk& payload,
             const std::vector<duckdb::idx_t>& filter);
  void ForgetTable();
  std::string TakeFirstKey();
  GroupBoundFilter& Filter() { return _filter; }

 private:
  enum class Counting : uint8_t {
    Alone,
    InRanges,
    ByHash,
  };

  void AddSample(duckdb::GroupedAggregateHashTable& table,
                 const duckdb::DataChunk& groups, size_t count);
  void AddToBatch(duckdb::GroupedAggregateHashTable& table, size_t created);
  bool CanCount(size_t own_groups) const;
  void CountBatch();
  void CountInRange(const SortedBatch& batch);
  void CountByHash(const SortedBatch& batch);
  void NoteKeys(const SortedBatch& batch);

  GroupBound& _bound;
  Counting _counting;
  KnownRows _own_rows;
  size_t _groups_in_ranges = 0;
  size_t _groups_outside = 0;
  GroupCounter _counter;
  GroupBoundFilter _filter;
  duckdb::SelectionVector _sel{STANDARD_VECTOR_SIZE};
  SelectedGroups _selected;

  const size_t _sample_rows;
  duckdb::DataChunk _sample;
  duckdb::SelectionVector _sample_sel{STANDARD_VECTOR_SIZE};
  duckdb::SelectionVector _created{STANDARD_VECTOR_SIZE};
  duckdb::Vector _addresses{duckdb::LogicalType::POINTER};

  const size_t _batch_rows;
  const size_t _counted_rows;
  duckdb::DataChunk _new_groups;
  duckdb::DataChunk _new_keys;
  duckdb::DataChunk _keyed;
  duckdb::DataChunk _batch;
  std::vector<duckdb::hash_t> _hashes;
  std::vector<duckdb::hash_t> _counted;
  std::vector<uint8_t> _is_new;
  BatchSorter _sorter;
  std::vector<KnownRows::Point> _points;
  std::string _first_key;
  std::string _last_key;
};

class FirstGroups {
 public:
  explicit FirstGroups(SharedGroups& first);

  size_t Select(std::span<const duckdb::hash_t> hashes,
                duckdb::SelectionVector& sel);
  bool AddTo(duckdb::GroupedAggregateHashTable& table,
             duckdb::DataChunk& groups, duckdb::DataChunk& payload,
             const std::vector<duckdb::idx_t>& filter);
  void StopAdding();

 private:
  SharedGroups& _first;
  bool _is_adding = true;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  duckdb::SelectionVector _sel{STANDARD_VECTOR_SIZE};
  SelectedGroups _selected;
};

}  // namespace irs
