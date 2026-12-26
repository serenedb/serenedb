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

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/base_aggregate_hashtable.hpp"
#include "iresearch/planner/group_limit.hpp"
#include "iresearch/storage/arena_allocator.hpp"

namespace duckdb {

struct PerfectHTScanState {
  explicit PerfectHTScanState(Allocator& allocator)
    : addresses(LogicalType::POINTER), aggregate_allocator(allocator) {}

  idx_t position = 0;
  idx_t end = 0;
  Vector addresses;
  ArenaAllocator aggregate_allocator;
};

class PerfectAggregateHashTable : public BaseAggregateHashTable {
 public:
  PerfectAggregateHashTable(ClientContext& context, Allocator& allocator,
                            const std::vector<LogicalType>& group_types,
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

  void TrackBound(idx_t column, const GroupLimit& group_limit);
  optional_idx TakeNewBound();
  bool IsTighterBound(idx_t bound, optional_idx previous) const {
    return !previous.IsValid() ||
           (bound_descends ? bound > previous.GetIndex()
                           : bound < previous.GetIndex());
  }
  Value BoundValue(idx_t bound, const LogicalType& type);

  idx_t GroupCount() const { return group_count; }

  //! Scan the slots of the HT from the scan's position to its end
  void Scan(PerfectHTScanState& scan, DataChunk& result,
            optional_idx bound = optional_idx());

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
  idx_t group_count = 0;

  //! The minimum values for each of the group columns
  std::vector<Value> group_minima;

  //! Reused selection vector
  SelectionVector sel;

  //! The active arena allocator used by the aggregates for their internal state
  std::unique_ptr<ArenaAllocator> aggregate_allocator;
  //! Owning arena allocators that this HT has data from
  std::vector<std::unique_ptr<ArenaAllocator>> stored_allocators;

  ClusteredAggrState clustered_state;

  std::vector<uint32_t> bound_value_groups;
  idx_t bound_value_count = 0;
  idx_t bound_column = 0;
  idx_t bound_shift = 0;
  idx_t bound_groups = 0;
  bool bound_counts_nulls = false;
  bool bound_descends = false;
  idx_t groups_within_bound = 0;
  optional_idx tracked_bound;

 private:
  bool IsWithinBound(idx_t value, idx_t bound) const {
    return value == 0 ? bound_counts_nulls
                      : value == bound || IsTighterBound(value, bound);
  }
  void AddBoundGroup(idx_t value) {
    if (!bound_value_groups.empty()) {
      bound_value_groups[value]++;
    }
    if (value == 0 ? bound_counts_nulls
                   : !tracked_bound.IsValid() ||
                       IsWithinBound(value, tracked_bound.GetIndex())) {
      groups_within_bound++;
    }
  }
  idx_t GroupsOfValue(idx_t value) const {
    return bound_value_groups.empty() ? group_is_set[value]
                                      : bound_value_groups[value];
  }
  idx_t FindFirstBound(idx_t counted_nulls);
  idx_t BoundColumnValue(idx_t group) const {
    return (group >> bound_shift) & (bound_value_count - 1);
  }
  //! Try adding a chunk using the clustered aggregation path. Returns false if
  //! not applicable.
  bool AddChunkClustered(uintptr_t* address_data, DataChunk& payload);
  data_ptr_t SetGroup(idx_t group, idx_t& new_count) {
    const auto state = data + group * tuple_size;
    if (!group_is_set[group]) {
      group_is_set[group] = true;
      group_count++;
      if (bound_groups > 0) {
        AddBoundGroup(BoundColumnValue(group));
      }
      FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses)[new_count++] =
        state;
    }
    return state;
  }
  void InitializeNewStates(idx_t new_count);
  void VerifyGroup(idx_t group) const;
  void MarkGroups(const uintptr_t* groups, idx_t count);
  //! Destroy the perfect aggregate HT (called automatically by the destructor)
  void Destroy();
};

}  // namespace duckdb
