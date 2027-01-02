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
#include "server/execution/aggregate/perfect_hash_budget.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/group_runs.hpp"
#include "server/execution/seen_ids.hpp"

namespace duckdb {

class PerfectAggregateHashTable : public BaseAggregateHashTable {
 public:
  PerfectAggregateHashTable(ClientContext& context, Allocator& allocator,
                            std::vector<LogicalType> payload_types_p,
                            std::vector<AggregateObject> aggregate_objects,
                            std::span<const PerfectHashKey> keys);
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
  std::span<const PerfectHashKey> keys;
  //! The total amount of groups
  idx_t total_groups;
  //! The tuple size
  idx_t tuple_size;

  // The actual pointer to the data
  data_ptr_t data;
  //! The owned data of the HT
  irs::ScratchVector<data_t> owned_data;
  //! The groups that have any entries
  irs::SeenIds seen_groups;
  //! The first group that has any entries, and the one behind the last
  idx_t first_group;
  idx_t end_group = 0;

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
  irs::SeenIds dictionary_entries;

 private:
  void AddDistinctGroups(DataChunk& groups);
  bool AddRuns(RowOperationsState& row_state, DataChunk& groups,
               DataChunk& payload);
  bool FindStates(DataChunk& groups, ClusteredAggr& clustered);
  bool FindDictionaryGroups(const DataChunk& groups);
  bool FindDictionaryStates(const SelectionVector& entries, idx_t count,
                            ClusteredAggr& clustered);
  [[noreturn]] void ThrowWrongEntry(idx_t group, idx_t new_count);
  idx_t GroupOfEntry(idx_t entry, idx_t new_count) {
    const auto group = dictionary_groups[entry];
    if (group >= total_groups) [[unlikely]] {
      ThrowWrongEntry(group, new_count);
    }
    return group;
  }
  void FindGroupIds(DataChunk& groups, idx_t count,
                    const sel_t* rows = nullptr);
  void AddGroups(idx_t count);
  void GroupsToStates(idx_t count);
  void FindGroupStates(idx_t count);
  data_ptr_t SetGroup(idx_t group, idx_t& new_count) {
    new_groups.AppendIf(new_count, group, seen_groups.Add(group));
    return data + group * tuple_size;
  }
  void InitializeNewStates(idx_t new_count);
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
