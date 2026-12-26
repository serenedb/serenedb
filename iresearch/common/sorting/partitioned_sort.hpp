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

#include "iresearch/common/sorting/sort_strategy.hpp"

namespace duckdb {

class PartitionedSort : public SortStrategy {
 public:
  PartitionedSort(ClientContext& client,
                  std::span<const BoundOrderByNode> order_bys,
                  const Types& payload_types,
                  const OperatorPartitionInfo& partition_info,
                  bool require_payload = false);

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& client) const override;
  SinkNextBatchType NextBatch(ExecutionContext&,
                              OperatorSinkNextBatchInput&) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(ClientContext& client,
                            OperatorSinkFinalizeInput& finalize) const override;
  ProgressData GetSinkProgress(
    ClientContext& context, GlobalSinkState& gstate,
    const ProgressData source_progress) const override;
  void Synchronize(ClientContext& client, const GlobalSinkState& source,
                   GlobalSinkState& target) const override;

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context, GlobalSinkState& sink) const override;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  void SortColumnData(ExecutionContext& context, hash_t hash_bin,
                      OperatorSinkFinalizeInput& finalize) const override;
  const ChunkRows& GetHashGroups(
    GlobalSourceState& global_state) const override;
  SourceResultType MaterializeColumnData(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const override;
  HashGroupPtr GetColumnData(idx_t hash_bin,
                             OperatorSourceInput& source) const override;
  SourceResultType MaterializeSortedRun(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const override;
  SortedRunPtr GetSortedRun(ClientContext& client, idx_t hash_bin,
                            OperatorSourceInput& source) const override;

 private:
  //! The partitions over which this is grouped (if any)
  const OperatorPartitionInfo& partition_info;
  //! The inner sort strategy
  std::unique_ptr<SortStrategy> child_strategy;
};

}  // namespace duckdb
