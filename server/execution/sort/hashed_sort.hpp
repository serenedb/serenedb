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

#include "server/execution/sort/strategy.hpp"

namespace duckdb {

class HashedSort : public SortStrategy {
 public:
  using Orders = std::vector<BoundOrderByNode>;

  static Orders GenerateOrderings(
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys,
    std::span<const std::unique_ptr<BaseStatistics>> partitions_stats);

  HashedSort(ClientContext& context,
             std::span<const std::unique_ptr<Expression>> partition_bys,
             std::span<const BoundOrderByNode> order_bys,
             const Types& payload_types,
             std::span<const std::unique_ptr<BaseStatistics>> partitions_stats,
             idx_t estimated_cardinality, bool group_partitions);

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const final;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& client) const final;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& batch) const final;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const final;
  SinkResultType SinkPayload(ExecutionContext& context,
                             const DataChunk& payload,
                             OperatorSinkInput& input) const;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const final;
  SinkFinalizeType Finalize(ClientContext& client,
                            OperatorSinkFinalizeInput& finalize) const final;
  void Synchronize(ClientContext& client, const GlobalSinkState& source,
                   GlobalSinkState& target) const final;

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context, GlobalSinkState& sink) const final;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  void SortColumnData(ExecutionContext& context, hash_t hash_bin,
                      OperatorSinkFinalizeInput& finalize) const final;

  void MaterializeColumnData(ExecutionContext& context, idx_t hash_bin,
                             OperatorSourceInput& source) const final;
  HashGroupPtr GetColumnData(idx_t hash_bin,
                             OperatorSourceInput& source) const final;
  irs::TrackedVector<idx_t> GetPartitionBegins(
    idx_t hash_bin, OperatorSourceInput& source) const final;

  SortedGroup GetSortedGroup(idx_t hash_bin,
                             GlobalSinkState& gstate) const final;

  const ChunkRows& GetChunkRows(GlobalSourceState& global_state) const final;

  void RegisterHyperLogLog(
    LocalSinkState& local_state,
    ParallelHyperLogLogLocalState& hll_state) const final;

 public:
  //! The host's estimated row count
  const idx_t estimated_cardinality;
  const bool group_partitions;
  //! Whether single-key hash groups can skip sorting
  bool can_bypass_single_key_sort = false;

  //! The ORDER BY sorting
  Orders orders;
  //! The partition columns
  std::vector<column_t> partition_ids;
  //! The payload columns corresponding to the PARTITION BY keys
  std::vector<column_t> partition_key_ids;
  //! The PARTITION BY key types
  std::vector<LogicalType> partition_key_types;
  //! The number of PARTITION BY keys
  const idx_t partition_key_count;
  //! Common sort description
  std::unique_ptr<Sort> sort;
};

}  // namespace duckdb
