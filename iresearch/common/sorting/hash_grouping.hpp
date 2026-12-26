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

#include <absl/numeric/int128.h>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/row_order_check.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/parallel/shared_steps.hpp"

namespace duckdb {

class HashedSort;

class HashBinTracker {
 public:
  void Update(const Vector& hashes, idx_t count, idx_t radix_bits);
  void Combine(const HashBinTracker& other, idx_t radix_bits);
  bool HasSingleHash(idx_t bin) const;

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
               TupleDataCollection& rows, std::vector<Batch> batches,
               idx_t max_sort_rows, bool has_single_hash);

  bool Run();

  std::unique_ptr<ColumnDataCollection> result;
  std::vector<idx_t> partition_begins;

 private:
  static constexpr idx_t SINGLE_UNIT_ROWS = 60 * STANDARD_VECTOR_SIZE;
  static constexpr idx_t SHARED_UNIT_ROWS = 15 * STANDARD_VECTOR_SIZE;
  static constexpr idx_t PREFETCH_ROWS = 32;
  static constexpr idx_t SAMPLE_ROWS = 256;

  enum Step : uint8_t {
    SAMPLE,
    ALLOCATE,
    LOCATE,
    ORDER_BATCHES,
    GROUP,
    MERGE,
    PLACE,
    COLLECT,
    SORT,
    COLLECT_SORTED,
    FINISH,
    STEP_COUNT,
  };

  struct Partition {
    hash_t hash;
    idx_t count = 0;
    idx_t begin = 0;
  };

  class PartitionTable {
   public:
    PartitionTable() : slots(INITIAL_SLOTS) {}

    uint32_t Find(hash_t hash);
    void Prefetch(const hash_t hash) const {
      __builtin_prefetch(&slots[hash & (slots.size() - 1)]);
    }

    std::vector<Partition> partitions;

   private:
    static constexpr idx_t INITIAL_SLOTS = 256;
    static constexpr uint32_t EMPTY = std::numeric_limits<uint32_t>::max();

    struct Slot {
      hash_t hash = 0;
      uint32_t partition = EMPTY;
    };

    Slot& FindSlot(hash_t hash);

    std::vector<Slot> slots;
  };

  struct SortKeys {
    std::vector<Vector> vectors;
    std::vector<string_t> keys;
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

  bool HasOrder() const;
  bool HasScalarOrder() const;
  bool TryGroup();
  void Allocate();
  void Locate(idx_t unit);
  void OrderBatches();
  void Sample();
  void Group(idx_t unit);
  void Merge();
  void Place(idx_t unit);
  void Collect(idx_t unit, bool is_sorted);
  void Sort(idx_t unit);
  void Finish(bool grouped);

  template<typename OP>
  void ForEachRow(idx_t unit, OP&& operation) const;
  hash_t GetHash(idx_t row) const;
  void Gather(TupleDataScanState& state, data_ptr_t* row_locations, idx_t count,
              DataChunk& chunk) const;
  SortKeys CreateSortKeys(data_ptr_t* row_locations, idx_t count) const;
  std::vector<absl::uint128> CreateSortItems(data_ptr_t* row_locations,
                                             idx_t count) const;
  bool Check(RowOrderCheck& order_check, const DataChunk& chunk,
             idx_t partition_starts, bool is_sorted);

  ClientContext& client;
  const HashedSort& hashed_sort;
  TupleDataCollection& rows;
  std::vector<Batch> batches;
  std::vector<idx_t> batch_begins;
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

  AllocatedData location_data;
  AllocatedData group_data;
  AllocatedData ordered_data;
  data_ptr_t* locations = nullptr;
  uint32_t* groups = nullptr;
  data_ptr_t* ordered = nullptr;

  std::vector<PartitionTable> tables;
  std::vector<std::vector<idx_t>> positions;
  std::vector<Partition> partitions;
  std::vector<idx_t> sort_units;
  idx_t largest = 0;
  std::vector<std::unique_ptr<ColumnDataCollection>> collected;
};

}  // namespace duckdb
