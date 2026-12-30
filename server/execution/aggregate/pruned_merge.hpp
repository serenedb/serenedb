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
#include <cstddef>
#include <cstdint>
#include <memory>

#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/execution/aggregate/group_pruning.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"

namespace irs {

struct PrunedMergeInput {
  duckdb::GroupPruning& pruning;
  duckdb::RowBins& bins;
  duckdb::TopCandidates* candidates;
  const duckdb::TupleDataLayout& layout;
  size_t radix_bits;
  size_t most_slice_bits;
  size_t table_groups;
  size_t most_capacity;
  double mean_amount;
  bool has_combined_rows;

  size_t SliceBits(size_t rows) const;
  size_t CapacityFor(size_t groups) const;
};

enum class RowFilter : uint8_t {
  WaitsForFloor,
  DropsRows,
  Off,
};

struct PrunedMergePlan {
  size_t rows;
  double rows_per_group;
  bool may_pack;
  RowFilter filter = RowFilter::WaitsForFloor;
  bool heaviest_first = false;
  bool is_open = false;
  size_t slice_bits = 0;
  size_t capacity = 0;
};

PrunedMergePlan PlanMerge(const PrunedMergeInput& input,
                          duckdb::TupleDataCollection& rows);

class PrunedMerge {
 public:
  PrunedMerge(const PrunedMergeInput& input, const PrunedMergePlan& plan,
              duckdb::GroupedAggregateHashTable& table,
              std::unique_ptr<duckdb::TupleDataCollection>& rows,
              duckdb::ValidityMask& alive);

  size_t Run(std::atomic<duckdb::idx_t>& merged_chunks);

 private:
  static constexpr size_t kMaskWords =
    duckdb::ValidityMask::STANDARD_ENTRY_COUNT;

  bool NextChunk();
  size_t MergeChunk();
  void CombineRows(const duckdb::SelectionVector& sel, size_t count);
  bool IsTableFull() const {
    return _table.Count() + STANDARD_VECTOR_SIZE > _table.ResizeThreshold();
  }
  void TryStartFilter();
  void ClosePlan();
  void Slice(size_t bits);
  size_t KeptRows(size_t rows) const;

  const PrunedMergeInput& _input;
  PrunedMergePlan _plan;
  duckdb::GroupedAggregateHashTable& _table;
  duckdb::ValidityMask& _alive;
  duckdb::GroupedAggregateHashTable::PartitionChunks _chunks;
  duckdb::validity_t _kept[kMaskWords];
  duckdb::validity_t _dropped[kMaskWords];
  duckdb::SelectionVector _kept_rows{STANDARD_VECTOR_SIZE};
};

}  // namespace irs
