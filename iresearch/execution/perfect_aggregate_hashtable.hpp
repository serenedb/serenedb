////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/base_aggregate_hashtable.hpp"
#include "iresearch/storage/arena_allocator.hpp"

namespace duckdb {

class PerfectAggregateHashTable : public BaseAggregateHashTable {
 public:
  PerfectAggregateHashTable(ClientContext& context, Allocator& allocator,
                            std::span<const LogicalType> group_types,
                            std::vector<LogicalType> payload_types_p,
                            std::vector<AggregateObject> aggregate_objects,
                            std::vector<Value> group_minima,
                            std::vector<idx_t> required_bits);
  ~PerfectAggregateHashTable() override;

 public:
  //! Add the given data to the HT
  void AddChunk(DataChunk& groups, DataChunk& payload);

  //! Combines the target perfect aggregate HT into this one
  void Combine(PerfectAggregateHashTable& other);

  idx_t Capacity() const { return total_groups; }

  //! Scan the HT starting from the scan_position
  void Scan(idx_t& scan_position, DataChunk& result);

 protected:
  Vector addresses;
  Vector new_state_addresses;
  //! The required bits per group
  std::vector<idx_t> required_bits;
  //! The total required bits for the HT (this determines the max capacity)
  idx_t total_required_bits;
  //! The total amount of groups
  idx_t total_groups;
  //! The tuple size
  idx_t tuple_size;
  //! The number of grouping columns
  idx_t grouping_columns;

  // The actual pointer to the data
  data_ptr_t data;
  //! The owned data of the HT
  std::unique_ptr<data_t[]> owned_data;
  //! Information on whether or not a specific group has any entries
  std::unique_ptr<bool[]> group_is_set;

  //! The minimum values for each of the group columns
  std::vector<Value> group_minima;

  //! Reused selection vector
  SelectionVector sel;

  //! The active arena allocator used by the aggregates for their internal state
  std::unique_ptr<ArenaAllocator> aggregate_allocator;
  //! Owning arena allocators that this HT has data from
  std::vector<std::unique_ptr<ArenaAllocator>> stored_allocators;

  ClusteredAggrState clustered_state;

 private:
  //! Try adding a chunk using the clustered aggregation path. Returns false if
  //! not applicable.
  bool AddChunkClustered(uintptr_t* address_data, DataChunk& payload);
  data_ptr_t SetGroup(idx_t group, idx_t& new_count) {
    const auto state = data + group * tuple_size;
    if (!group_is_set[group]) {
      group_is_set[group] = true;
      FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses)[new_count++] =
        state;
    }
    return state;
  }
  void InitializeNewStates(idx_t new_count);
  //! Destroy the perfect aggregate HT (called automatically by the destructor)
  void Destroy();
};

}  // namespace duckdb
