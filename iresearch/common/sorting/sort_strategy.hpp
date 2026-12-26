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

#include "iresearch/common/sorting/sort.hpp"

namespace duckdb {

class ParallelHyperLogLogLocalState;

class SortStrategy {
 public:
  using Types = std::vector<LogicalType>;
  using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;
  using SortedRunPtr = std::unique_ptr<SortedRun>;

  static std::unique_ptr<SortStrategy> Factory(
    ClientContext& context,
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys, const Types& payload_types,
    std::span<const std::unique_ptr<BaseStatistics>> partitions_stats,
    const OperatorPartitionInfo& partition_info, idx_t estimated_cardinality,
    bool require_payload = false, bool for_window = false);

  explicit SortStrategy(const Types& input_types);
  virtual ~SortStrategy() = default;

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  virtual std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const = 0;
  virtual std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& client) const = 0;
  virtual SinkNextBatchType NextBatch(ExecutionContext&,
                                      OperatorSinkNextBatchInput&) const;
  virtual SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                              OperatorSinkInput& input) const = 0;
  virtual SinkCombineResultType Combine(
    ExecutionContext& context, OperatorSinkCombineInput& input) const = 0;
  virtual SinkFinalizeType Finalize(
    ClientContext& client, OperatorSinkFinalizeInput& finalize) const = 0;
  virtual ProgressData GetSinkProgress(
    ClientContext& context, GlobalSinkState& gstate,
    const ProgressData source_progress) const = 0;
  virtual void Synchronize(ClientContext& client, const GlobalSinkState& source,
                           GlobalSinkState& target) const;

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  virtual std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const;
  virtual std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context, GlobalSinkState& sink) const = 0;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  virtual void SortColumnData(ExecutionContext& context, hash_t hash_bin,
                              OperatorSinkFinalizeInput& finalize) const;

  virtual SourceResultType MaterializeColumnData(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const = 0;
  virtual HashGroupPtr GetColumnData(idx_t hash_bin,
                                     OperatorSourceInput& source) const = 0;
  virtual std::vector<idx_t> GetPartitionBegins(
    idx_t hash_bin, OperatorSourceInput& source) const;

  virtual SourceResultType MaterializeSortedRun(
    ExecutionContext& context, idx_t hash_bin,
    OperatorSourceInput& source) const = 0;
  virtual SortedRunPtr GetSortedRun(ClientContext& client, idx_t hash_bin,
                                    OperatorSourceInput& source) const = 0;

  // The chunk and row counts of the hash groups.
  struct ChunkRow {
    idx_t chunks = 0;
    idx_t count = 0;
  };
  using ChunkRows = std::vector<ChunkRow>;
  virtual const ChunkRows& GetHashGroups(
    GlobalSourceState& global_state) const = 0;

  virtual void RegisterHyperLogLog(
    LocalSinkState& local_state,
    ParallelHyperLogLogLocalState& hll_state) const;

 public:
  //! The inserted data schema
  Types payload_types;
  //! Input columns in the sorted output
  std::vector<column_t> scan_ids;
  //! Key columns in the sorted output. Needed for prefix computations.
  std::vector<column_t> sort_ids;
};

}  // namespace duckdb
