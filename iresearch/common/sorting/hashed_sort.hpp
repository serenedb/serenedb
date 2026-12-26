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

class HashedSort : public SortStrategy {
 public:
  using Orders = std::vector<BoundOrderByNode>;
  using Types = std::vector<LogicalType>;
  using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;
  using SortedRunPtr = std::unique_ptr<SortedRun>;

  static void GenerateOrderings(
    Orders& partitions, Orders& orders,
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys,
    std::span<const std::unique_ptr<BaseStatistics>> partitions_stats);

  HashedSort(ClientContext& context,
             std::span<const std::unique_ptr<Expression>> partition_bys,
             std::span<const BoundOrderByNode> order_bys,
             const Types& payload_types,
             std::span<const std::unique_ptr<BaseStatistics>> partitions_stats,
             idx_t estimated_cardinality, bool require_payload = false,
             bool group_partitions = false);

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& client) const override;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& batch) const override;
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

  const ChunkRows& GetHashGroups(
    GlobalSourceState& global_state) const override;

  void RegisterHyperLogLog(
    LocalSinkState& local_state,
    ParallelHyperLogLogLocalState& hll_state) const override;

 public:
  //! The host's estimated row count
  const idx_t estimated_cardinality;
  const bool group_partitions;

  //! The PARTITION BY sorting
  Orders partitions;
  //! The ORDER BY sorting
  Orders orders;
  //! The partition columns
  std::vector<column_t> partition_ids;
  //! The payload columns corresponding to the PARTITION BY keys
  std::vector<column_t> partition_key_ids;
  //! The PARTITION BY key types
  std::vector<LogicalType> partition_key_types;
  //! The number of PARTITION BY keys
  idx_t partition_key_count = 0;
  //! Whether single-key hash groups can skip sorting
  bool can_bypass_single_key_sort = false;
  //! Are we creating a dummy payload column?
  bool force_payload = false;
  // Key columns that must be computed
  std::vector<std::unique_ptr<Expression>> sort_exprs;
  //! Common sort description
  std::unique_ptr<Sort> sort;
};

}  // namespace duckdb
