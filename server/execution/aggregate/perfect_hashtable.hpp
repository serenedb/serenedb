////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <memory>
#include <span>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/base_hashtable.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/execution/aggregate/group_limits.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/group_runs.hpp"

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
  //! The groups that the last added chunk brought into the HT
  std::span<const sel_t> NewGroups() const {
    return {new_groups.data(), new_group_count};
  }

  //! Combines the target perfect aggregate HT into this one
  void Combine(PerfectAggregateHashTable& other);
  void Combine(
    const irs::Workers& workers,
    std::span<const std::unique_ptr<PerfectAggregateHashTable>> others);
  bool CombinesQuickly() const;

  idx_t Capacity() const { return total_groups; }

  //! Scan the HT starting from the scan_position, without the groups that the
  //! limit doesn't reach
  void Scan(idx_t& scan_position, DataChunk& result,
            optional_ptr<const irs::SlotLimit> limit);

 protected:
  Vector addresses;
  Vector new_state_addresses;
  //! The required bits per group
  std::vector<idx_t> required_bits;
  //! The total required bits for the HT (this determines the max capacity)
  idx_t total_required_bits{0};
  //! The total amount of groups
  idx_t total_groups;
  //! The tuple size
  idx_t tuple_size;
  //! The number of grouping columns
  idx_t grouping_columns;

  // The actual pointer to the data
  data_ptr_t data;
  //! The owned data of the HT
  irs::ScratchVector<data_t> owned_data;
  //! Information on whether or not a specific group has any entries
  irs::TrackedVector<uint8_t> group_is_set;
  //! The first group that has any entries, and the one behind the last
  idx_t first_group;
  idx_t end_group = 0;

  //! The minimum values for each of the group columns
  std::vector<Value> group_minima;

  SelectionVector new_groups;
  idx_t new_group_count = 0;

  //! The active arena allocator used by the aggregates for their internal state
  std::unique_ptr<ArenaAllocator> aggregate_allocator;
  //! Owning arena allocators that this HT has data from
  std::vector<std::unique_ptr<ArenaAllocator>> stored_allocators;

  ClusteredAggrState clustered_state;
  GroupRuns runs;

  std::string dictionary_id;
  irs::ScratchVector<uintptr_t> dictionary_groups;
  irs::TrackedVector<uintptr_t> dictionary_addresses;

 private:
  void AddDistinctGroups(DataChunk& groups);
  bool AddRuns(RowOperationsState& row_state, DataChunk& groups,
               DataChunk& payload);
  bool FindStates(DataChunk& groups, ClusteredAggr& clustered);
  bool FindDictionaryStates(const Vector& group);
  void FindGroupIds(DataChunk& groups, idx_t count,
                    const sel_t* rows = nullptr);
  void FindGroupStates(idx_t count);
  data_ptr_t SetGroup(idx_t group, idx_t& new_count) {
    if (!group_is_set[group]) {
      group_is_set[group] = true;
      first_group = std::min(first_group, group);
      end_group = std::max(end_group, group + 1);
      new_groups.set_index(new_count++, group);
    }
    return data + group * tuple_size;
  }
  void InitializeNewStates(idx_t new_count);
  template<typename Visit>
  idx_t VisitGroups(idx_t from, idx_t end, Visit visit) const;
  bool HoldsStatesApart() const {
    return layout_ptr->HasDestructor() ||
           aggregate_allocator->SizeInBytes() != 0;
  }
  void AddRange(const PerfectAggregateHashTable& other) {
    first_group = std::min(first_group, other.first_group);
    end_group = std::max(end_group, other.end_group);
  }
  struct CombineVectors {
    Vector source_addresses{LogicalType::POINTER};
    Vector target_addresses{LogicalType::POINTER};
    Vector created_addresses{LogicalType::POINTER};
  };
  void CombineGroups(const PerfectAggregateHashTable& other, idx_t begin,
                     idx_t end, ArenaAllocator& arena, CombineVectors& vectors);
  void TakeAllocator(PerfectAggregateHashTable& other);
  //! Destroy the perfect aggregate HT (called automatically by the destructor)
  void Destroy();
};

}  // namespace duckdb
