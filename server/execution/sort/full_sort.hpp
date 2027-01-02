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

#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/sort/strategy.hpp"

namespace duckdb {

class FullSort : public SortStrategy {
 public:
  using Orders = std::vector<BoundOrderByNode>;

  struct Run {
    idx_t batch;
    idx_t ordinal;
    std::unique_ptr<ColumnDataCollection> rows;

    bool IsEarlier(const Run& other) const {
      return batch != other.batch ? batch < other.batch
                                  : ordinal < other.ordinal;
    }
  };

  FullSort(ClientContext& client, std::span<const BoundOrderByNode> order_bys,
           const Types& payload_types, bool may_be_ordered,
           idx_t partition_key_count, idx_t estimated_cardinality);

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
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const final;
  SinkFinalizeType Finalize(ClientContext& client,
                            OperatorSinkFinalizeInput& finalize) const final;
  ProgressData GetSinkProgress(const GlobalSinkState& gstate,
                               const ProgressData& source_progress) const final;

  DataChunk& ComputePayload(DataChunk& chunk, LocalSinkState& lstate) const;
  bool TryCollect(OperatorSinkInput& input) const;
  bool IsOrdered(const GlobalSinkState& gstate) const;
  idx_t GetCollectedSize(const LocalSinkState& lstate) const;
  irs::TrackedVector<Run> TakeRuns(GlobalSinkState& gstate,
                                   optional_ptr<LocalSinkState> owner) const;
  bool HasOrder() const { return orders.size() > partition_key_count; }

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

  SortedGroup GetSortedGroup(idx_t hash_bin,
                             GlobalSinkState& gstate) const final;

  const ChunkRows& GetChunkRows(GlobalSourceState& global_state) const final;

 public:
  // OVER(...) (sorting)
  Orders orders;
  const bool may_be_ordered;
  const idx_t partition_key_count;
  const idx_t estimated_cardinality;
  //! Common sort description
  std::unique_ptr<Sort> sort;
};

}  // namespace duckdb
