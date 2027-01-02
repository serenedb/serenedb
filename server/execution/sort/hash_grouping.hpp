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

#include <atomic>
#include <memory>
#include <vector>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/sort/hash_partition_table.hpp"
#include "server/execution/sort/hashed_sort.hpp"
#include "server/execution/sort/row_order_check.hpp"

namespace duckdb {

class HashBinTracker {
 public:
  void Update(const Vector& hashes, idx_t count, idx_t radix_bits);
  void Combine(const HashBinTracker& other, idx_t radix_bits);
  bool HasSingleHash(const idx_t bin) const {
    return is_active && bin < bins.size() && bins[bin].all == bins[bin].any;
  }

 private:
  struct Bin {
    hash_t all = ~hash_t(0);
    hash_t any = 0;
  };

  void Resize(idx_t radix_bits);

  std::vector<Bin> bins;
  bool is_active = true;
};

class HashGrouping {
 public:
  struct Batch {
    idx_t begin;
    idx_t end;
    idx_t index;
    bool backwards = false;
  };

  HashGrouping(ClientContext& client, const HashedSort& hashed_sort,
               TupleDataCollection& rows, irs::TrackedVector<Batch> batches,
               idx_t max_sort_rows, idx_t thread_rows_left,
               bool has_single_hash);

  bool Run();

  std::unique_ptr<ColumnDataCollection> result;
  irs::TrackedVector<idx_t> partition_begins;

 private:
  static constexpr idx_t PREFETCH_ROWS = 32;
  static constexpr idx_t SAMPLE_ROWS = 256;

  enum Step : uint8_t {
    SAMPLE,
    ALLOCATE_LOCATIONS,
    LOCATE,
    CHOOSE,
    PREPARE_GROUPS,
    GROUP,
    MERGE,
    PLACE,
    COLLECT,
    SORT,
    COLLECT_SORTED,
    FINISH,
    STEP_COUNT,
  };

  struct SortKeys {
    std::vector<Vector> vectors;
    irs::TrackedVector<string_t> keys;
  };

  struct Breaks {
    idx_t pairs = 0;
    idx_t rises = 0;
    idx_t falls = 0;

    void Add(const string_t& prev, const string_t& curr) {
      ++pairs;
      rises += prev < curr;
      falls += curr < prev;
    }
    bool IsUnordered() const { return std::min(rises, falls) * 8 > pairs; }
  };

  bool HasOrder() const {
    return hashed_sort.orders.size() > hashed_sort.partition_key_count;
  }
  bool TryGroup();
  void AllocateLocations();
  void AllocateGroups();
  void Locate(idx_t unit);
  bool SortsFaster() const;
  void OrderBatches();
  void Sample();
  void Group(idx_t unit);
  void Merge();
  void Place(idx_t unit);
  void Collect(idx_t unit, bool is_sorted);
  void Sort(idx_t unit);
  void Finish(bool grouped);

  template<typename Visit>
  void ForEachRow(idx_t unit, Visit&& visit) const;
  hash_t GetHash(const idx_t row) const {
    return Load<hash_t>(locations[row] + hash_offset);
  }
  void Gather(TupleDataScanState& state, data_ptr_t* row_locations, idx_t count,
              DataChunk& chunk) const;
  template<typename Visit>
  void GatherSortColumns(data_ptr_t* row_locations, idx_t count,
                         Visit&& visit) const;
  SortKeys CreateSortKeys(data_ptr_t* row_locations, idx_t count) const;
  idx_t CountKeyChanges(const DataChunk& chunk, Vector& orders) const;
  bool Check(RowOrderCheck& order_check, Vector& key_orders,
             const DataChunk& chunk, idx_t partition_steps, bool is_sorted);

  ClientContext& client;
  const HashedSort& hashed_sort;
  TupleDataCollection& rows;
  irs::TrackedVector<Batch> batches;
  irs::TrackedVector<idx_t> batch_begins;
  const idx_t max_sort_rows;
  const bool has_single_hash;
  const idx_t count;
  const idx_t unit_rows;
  const idx_t units;
  const idx_t hash_offset;

  SharedSteps steps;
  std::atomic<bool> claimed{false};
  std::atomic<bool> collided{false};
  std::atomic<bool> sorted_collided{false};
  std::atomic<bool> unordered{false};
  bool needs_sort = false;
  bool sorts_faster = false;

  AllocatedData location_data;
  AllocatedData group_data;
  AllocatedData ordered_data;
  data_ptr_t* locations = nullptr;
  uint32_t* groups = nullptr;
  data_ptr_t* ordered = nullptr;

  irs::TrackedVector<HashPartitionTable> tables;
  irs::TrackedVector<irs::ScratchVector<idx_t>> positions;
  irs::TrackedVector<HashPartition> partitions;
  irs::TrackedVector<idx_t> sort_units;
  idx_t largest = 0;
  irs::TrackedVector<std::unique_ptr<ColumnDataCollection>> collected;
};

}  // namespace duckdb
