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

#include "iresearch/common/sorting/full_sort.hpp"
#include "iresearch/common/sorting/hashed_sort.hpp"

namespace duckdb {

class ClusteredSort : public SortStrategy {
 public:
  using Orders = std::vector<BoundOrderByNode>;

  ClusteredSort(
    ClientContext& client,
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys, const Types& input_types,
    std::span<const std::unique_ptr<BaseStatistics>> partition_stats,
    idx_t estimated_cardinality, bool require_payload);

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& client) const override;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& batch) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& sink) const override;
  SinkCombineResultType Combine(
    ExecutionContext& context,
    OperatorSinkCombineInput& combine) const override;
  SinkFinalizeType Finalize(ClientContext& client,
                            OperatorSinkFinalizeInput& finalize) const override;
  ProgressData GetSinkProgress(
    ClientContext& client, GlobalSinkState& gstate,
    const ProgressData source_progress) const override;

  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& client, GlobalSinkState& sink) const override;

  void SortColumnData(ExecutionContext& context, hash_t hash_bin,
                      OperatorSinkFinalizeInput& finalize) const override;
  SourceResultType MaterializeColumnData(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const override;
  HashGroupPtr GetColumnData(idx_t hash_bin,
                             OperatorSourceInput& source) const override;
  std::vector<idx_t> GetPartitionBegins(
    idx_t hash_bin, OperatorSourceInput& source) const override;
  SourceResultType MaterializeSortedRun(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const override;
  SortedRunPtr GetSortedRun(ClientContext& client, idx_t hash_bin,
                            OperatorSourceInput& source) const override;
  const ChunkRows& GetHashGroups(GlobalSourceState& gstate) const override;

  void HashRuns(ClientContext& client, std::span<FullSort::Run> runs,
                GlobalSinkState& hashed_state) const;

 private:
  void HashRuns(ExecutionContext& context, std::span<FullSort::Run> runs,
                OperatorSinkInput& hashed_sink) const;
  void MoveToHashed(ExecutionContext& context, OperatorSinkInput& sink) const;

  const HashedSort hashed;
  const FullSort ordered;
};

}  // namespace duckdb
