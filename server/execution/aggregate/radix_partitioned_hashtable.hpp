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

#include <optional>
#include <span>

#include "server/execution/aggregate/group_limits.hpp"
#include "server/execution/aggregate/grouping_set_table.hpp"

namespace duckdb {

class GlobalSinkState;
class LocalSinkState;

struct AggregatePartition;

struct GroupsSeen {
  double tables = 0;
  double rows = 0;
  double lookups = 0;
  double groups = 0;
  double bytes = 0;
  double rows_of_top = 0;
  double earlier_rows = 0;
  double earlier_groups = 0;
};

class RadixPartitionedHashTable final : public GroupingSetTable {
 public:
  static constexpr idx_t PARTITIONED_CAPACITY = 32768;

  RadixPartitionedHashTable(GroupingSet& grouping_set,
                            const GroupedAggregateData& op,
                            TupleDataValidityType group_validity);

 public:
  void AddParams(InsertionOrderPreservingMap<std::string>& result) const;

 public:
  //! Sink Interface
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context, const AggregateInput& input) const;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const;
  void ResetGlobalSinkState(ClientContext& context, GlobalSinkState& gstate,
                            idx_t thread_count) const;
  void AdjustScheduledWorkers(ClientContext& context, GlobalSinkState& gstate,
                              idx_t scheduled_workers) const;
  void ResetLocalSinkState(ExecutionContext& context, GlobalSinkState& gstate,
                           LocalSinkState& lstate) const;

  std::optional<GroupsSeen> LookAtGroups(const GlobalSinkState& gstate,
                                         const LocalSinkState& lstate,
                                         std::span<uint64_t> key_bits,
                                         bool counts_top) const;
  static idx_t AddedGroups(const LocalSinkState& lstate);
  static void DecideLimit(GlobalSinkState& gstate, irs::GroupLimiter limiter,
                          double expected_groups);
  static void LeaveMemoryWithin(GlobalSinkState& gstate,
                                std::shared_ptr<irs::GroupBound> bound);
  void TakeTable(GlobalSinkState& gstate, LocalSinkState& lstate,
                 std::unique_ptr<GroupedAggregateHashTable> table) const;
  void TakeGroups(ExecutionContext& context, GlobalSinkState& gstate,
                  LocalSinkState& lstate,
                  std::unique_ptr<GroupedAggregateHashTable> groups) const;
  void TakeRows(ExecutionContext& context, GlobalSinkState& gstate,
                LocalSinkState& lstate, std::span<data_ptr_t> rows) const;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input,
                      DataChunk& aggregate_input_chunk,
                      const std::vector<idx_t>& filter) const;
  SinkResultType SinkGroups(ExecutionContext& context, DataChunk& groups,
                            OperatorSinkInput& input, DataChunk& payload,
                            const std::vector<idx_t>& filter) const;
  void Combine(ExecutionContext& context, GlobalSinkState& gstate,
               LocalSinkState& lstate) const;
  void Finalize(ClientContext& context, GlobalSinkState& gstate) const;

 public:
  //! Source interface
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

  ProgressData GetProgress(ClientContext& context, GlobalSinkState& sink_p,
                           GlobalSourceState& gstate) const;

  idx_t MaxThreads(GlobalSinkState& sink) const;
};

}  // namespace duckdb
