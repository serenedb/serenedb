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

#include <array>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/bit_tree.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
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
                            std::vector<idx_t> required_bits,
                            idx_t total_groups);
  ~PerfectAggregateHashTable() override;

 public:
  struct ScanState {
    explicit ScanState(Allocator& allocator)
      : arena(allocator), row_state(arena), addresses(LogicalType::POINTER) {}

    ArenaAllocator arena;
    RowOperationsState row_state;
    Vector addresses;
    idx_t position = 0;
    idx_t end = 0;
    std::array<sel_t, STANDARD_VECTOR_SIZE> groups;
  };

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
  void Clear();

  idx_t GroupCount() const { return group_count; }

  //! Scan the HT between the positions of the state, without the groups that
  //! the limit doesn't reach
  void Scan(ScanState& state, DataChunk& result,
            optional_ptr<const irs::SlotLimit> limit) const;

 protected:
  Vector addresses;
  Vector new_state_addresses;
  //! The required bits per group
  std::vector<idx_t> required_bits;
  //! The total required bits for the HT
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
  AllocatedData owned_data;
  //! The groups that have any entries
  irs::BitTree known_groups;
  idx_t group_count = 0;

  //! The minimum values for each of the group columns
  std::vector<Value> group_minima;

  std::array<sel_t, STANDARD_VECTOR_SIZE> new_groups;
  idx_t new_group_count = 0;

  //! The active arena allocator used by the aggregates for their internal state
  std::unique_ptr<ArenaAllocator> aggregate_allocator;
  //! Owning arena allocators that this HT has data from
  std::vector<std::unique_ptr<ArenaAllocator>> stored_allocators;

  ClusteredAggrState clustered_state;
  GroupRuns runs;

  std::string dictionary_id;
  irs::ScratchVector<uintptr_t> dictionary_groups;
  std::vector<uintptr_t> dictionary_addresses;

 private:
  struct CombineState {
    explicit CombineState(ArenaAllocator& arena)
      : row_state(arena),
        sources(LogicalType::POINTER),
        targets(LogicalType::POINTER) {}

    RowOperationsState row_state;
    Vector sources;
    Vector targets;
    std::array<sel_t, STANDARD_VECTOR_SIZE> groups;
  };

  static constexpr idx_t GROUPS_PER_WORD = 64;

  void AddDistinctGroups(DataChunk& groups);
  bool AddRuns(RowOperationsState& row_state, DataChunk& groups,
               DataChunk& payload);
  bool FindStates(DataChunk& groups, ClusteredAggr& clustered);
  bool FindDictionaryStates(const Vector& group);
  void FindGroupIds(DataChunk& groups, idx_t count,
                    const sel_t* rows = nullptr);
  void FindGroupStates(idx_t count);
  IRS_FORCE_INLINE data_ptr_t SetGroup(uint64_t* const known, const idx_t group,
                                       idx_t& new_count) {
    auto& word = known[group / GROUPS_PER_WORD];
    const auto bit = uint64_t{1} << (group % GROUPS_PER_WORD);
    if ((word & bit) == 0) [[unlikely]] {
      if (word == 0) {
        known_groups.SetAbove(group / GROUPS_PER_WORD);
      }
      word |= bit;
      new_groups[new_count++] = static_cast<sel_t>(group);
    }
    return data + group * tuple_size;
  }
  void SetNewGroups(idx_t count) {
    new_group_count = count;
    group_count += count;
    InitializeStates(NewGroups(), new_state_addresses);
  }
  void PointAt(std::span<const sel_t> groups, Vector& addresses) const;
  void InitializeStates(std::span<const sel_t> groups, Vector& addresses);
  void CombineStates(const PerfectAggregateHashTable& other,
                     std::span<const sel_t> groups, CombineState& state);
  bool HoldsStatesApart() const {
    return layout_ptr->HasDestructor() ||
           aggregate_allocator->SizeInBytes() != 0;
  }
  void TakeAllocator(PerfectAggregateHashTable& other);
  //! Destroy the perfect aggregate HT (called automatically by the destructor)
  void Destroy();
};

}  // namespace duckdb
