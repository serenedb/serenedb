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

#include "iresearch/execution/grouping_set_table.hpp"

namespace duckdb {

class GroupTopNTable final : public GroupingSetTable {
 public:
  GroupTopNTable(GroupingSet& grouping_set, const GroupedAggregateData& op,
                 TupleDataValidityType group_validity, idx_t offset);

  idx_t Offset() const { return offset; }

 public:
  void AddParams(InsertionOrderPreservingMap<std::string>& result) const;

 public:
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const;
  void ResetGlobalSinkState(ClientContext& context, GlobalSinkState& gstate,
                            idx_t thread_count) const;
  void AdjustScheduledWorkers(ClientContext& context, GlobalSinkState& gstate,
                              idx_t scheduled_workers) const;
  void ResetLocalSinkState(ExecutionContext& context, GlobalSinkState& gstate,
                           LocalSinkState& lstate) const;

  void Sink(ExecutionContext& context, DataChunk& chunk,
            OperatorSinkInput& input, DataChunk& aggregate_input_chunk,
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
  ProgressData GetProgress(ClientContext& context, GlobalSinkState& sink,
                           GlobalSourceState& gstate) const;
  idx_t MaxThreads(GlobalSinkState& sink) const;

 private:
  const idx_t offset;
};

}  // namespace duckdb
