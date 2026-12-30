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

#include <span>

#include "server/execution/sort/full_sort.hpp"
#include "server/execution/sort/hashed_sort.hpp"

namespace duckdb {

class ClusteredSort : public SortStrategy {
 public:
  using Orders = std::vector<BoundOrderByNode>;

  ClusteredSort(
    ClientContext& client,
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys, const Types& input_types,
    std::span<const std::unique_ptr<BaseStatistics>> partition_stats,
    idx_t estimated_cardinality);

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const final;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& client) const final;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& batch) const final;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& sink) const final;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& combine) const final;
  SinkFinalizeType Finalize(ClientContext& client,
                            OperatorSinkFinalizeInput& finalize) const final;
  ProgressData GetSinkProgress(const GlobalSinkState& gstate,
                               const ProgressData& source_progress) const final;

  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& client, GlobalSinkState& sink) const final;

  void SortColumnData(ExecutionContext& context, hash_t hash_bin,
                      OperatorSinkFinalizeInput& finalize) const final;
  void MaterializeColumnData(ExecutionContext& context, idx_t hash_bin,
                             OperatorSourceInput& source) const final;
  HashGroupPtr GetColumnData(idx_t hash_bin,
                             OperatorSourceInput& source) const final;
  irs::TrackedVector<idx_t> GetPartitionBegins(
    idx_t hash_bin, OperatorSourceInput& source) const final;
  const ChunkRows& GetChunkRows(GlobalSourceState& gstate) const final;

 private:
  void HashRuns(ClientContext& client, std::span<FullSort::Run> runs,
                GlobalSinkState& hashed_state) const;
  void HashRuns(ExecutionContext& context, std::span<FullSort::Run> runs,
                OperatorSinkInput& hashed_sink) const;
  std::unique_ptr<LocalSinkState> MoveToHashed(ExecutionContext& context,
                                               OperatorSinkInput& sink) const;

  const HashedSort hashed;
  const FullSort ordered;
};

}  // namespace duckdb
