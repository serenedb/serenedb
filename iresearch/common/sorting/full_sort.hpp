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

class FullSort : public SortStrategy {
 public:
  using Orders = std::vector<BoundOrderByNode>;

  struct Run {
    idx_t batch;
    idx_t ordinal;
    std::unique_ptr<ColumnDataCollection> rows;
  };

  FullSort(ClientContext& client, std::span<const BoundOrderByNode> order_bys,
           const Types& payload_types, bool require_payload = false,
           bool may_be_ordered = false, idx_t partition_key_count = 0);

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

  bool TryCollect(DataChunk& chunk, OperatorSinkInput& input) const;
  bool IsOrdered(const GlobalSinkState& gstate) const;
  idx_t GetCollectedSize(const LocalSinkState& lstate) const;
  std::vector<Run> TakeRuns(GlobalSinkState& gstate,
                            optional_ptr<LocalSinkState> owner = nullptr) const;
  bool HasOrder() const { return orders.size() > partition_key_count; }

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

  SourceResultType MaterializeSortedRun(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const override;
  SortedRunPtr GetSortedRun(ClientContext& client, idx_t hash_bin,
                            OperatorSourceInput& source) const override;

  const ChunkRows& GetHashGroups(
    GlobalSourceState& global_state) const override;

 public:
  // OVER(...) (sorting)
  Orders orders;
  Orders flipped_orders;
  //! Are we creating a dummy payload column?
  bool force_payload = false;
  const bool may_be_ordered;
  const idx_t partition_key_count;
  // Key columns that must be computed
  std::vector<std::unique_ptr<Expression>> sort_exprs;
  //! Common sort description
  std::unique_ptr<Sort> sort;

 private:
  SourceResultType MaterializeSortedData(ExecutionContext& context,
                                         bool build_runs,
                                         OperatorSourceInput& source) const;
};

}  // namespace duckdb
