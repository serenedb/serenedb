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

#include "server/execution/aggregate/grouping_set_table.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/planner/operator/group_limit.hpp"

namespace duckdb {

class GroupTopNTable final : public GroupingSetTable {
 public:
  GroupTopNTable(GroupingSet& grouping_set_p, const GroupedAggregateData& op_p,
                 TupleDataValidityType group_validity_p,
                 GroupLimit group_limit_p, bool is_sorted_p, idx_t offset_p)
    : GroupingSetTable(grouping_set_p, op_p, group_validity_p),
      group_limit(std::move(group_limit_p)),
      is_sorted(is_sorted_p),
      offset(offset_p) {}

  static bool Fits(ClientContext& context, const GroupedAggregateData& data,
                   const TupleDataLayout& layout);
  static bool Sorts(ClientContext& context, const GroupedAggregateData& data,
                    const GroupLimit& group_limit);

  bool IsSorted() const { return is_sorted; }
  idx_t Offset() const { return offset; }
  const GroupLimit& Limit() const { return group_limit; }
  bool MayTakeFirstGroups() const {
    return group_limit.MayTakeFirstGroups() &&
           group_limit.limit.GetIndex() > STANDARD_VECTOR_SIZE;
  }

 public:
  void AddParams(InsertionOrderPreservingMap<std::string>& result) const;

 public:
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context, const AggregateInput& input) const;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const;
  void ResetGlobalSinkState(ClientContext& context, GlobalSinkState& gstate,
                            idx_t thread_count) const;
  void AdjustScheduledWorkers(ClientContext& context, GlobalSinkState& gstate,
                              idx_t scheduled_workers) const {
    ResetGlobalSinkState(context, gstate, scheduled_workers);
  }
  void ResetLocalSinkState(ExecutionContext& context, GlobalSinkState& gstate,
                           LocalSinkState& lstate) const;

  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input,
                      DataChunk& aggregate_input_chunk,
                      const std::vector<idx_t>& filter) const;
  void Combine(ExecutionContext& context, GlobalSinkState& gstate,
               LocalSinkState& lstate) const;
  void Finalize(ClientContext& context, GlobalSinkState& gstate) const;

 public:
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context) const;
  void ResetGlobalSourceState(ClientContext& context,
                              GlobalSourceState& gstate) const;
  void ResetLocalSourceState(ExecutionContext& context,
                             LocalSourceState& lstate) const;

  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           GlobalSinkState& sink,
                           OperatorSourceInput& input) const;
  void Release(GlobalSinkState& sink) const;
  ProgressData GetProgress(ClientContext& context, GlobalSinkState& sink,
                           GlobalSourceState& gstate) const;
  idx_t MaxThreads(GlobalSinkState& sink) const;

 private:
  const GroupLimit group_limit;
  const bool is_sorted;
  const idx_t offset;
};

}  // namespace duckdb
