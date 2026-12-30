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
#include "server/execution/expression/executor.hpp"
#include "server/execution/sort/sort.hpp"

namespace duckdb {

class ParallelHyperLogLogLocalState;

class SortPayload {
 public:
  SortPayload(ClientContext& client, const std::vector<LogicalType>& types,
              const std::vector<std::unique_ptr<Expression>>& sort_exprs);

  DataChunk& Compute(DataChunk& input);
  DataChunk& Rows() { return rows; }

 private:
  ExpressionExecutor executor;
  DataChunk computed;
  DataChunk rows;
};

class SortStrategy {
 public:
  using Types = std::vector<LogicalType>;
  using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;

  static std::unique_ptr<SortStrategy> Factory(
    ClientContext& context,
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys, const Types& payload_types,
    std::span<const std::unique_ptr<BaseStatistics>> partitions_stats,
    const OperatorPartitionInfo& partition_info, idx_t estimated_cardinality);
  static std::unique_ptr<SortStrategy> ForWindow(
    ClientContext& context,
    std::span<const std::unique_ptr<Expression>> partition_bys,
    std::span<const BoundOrderByNode> order_bys, const Types& payload_types,
    std::span<const std::unique_ptr<BaseStatistics>> partitions_stats,
    const OperatorPartitionInfo& partition_info, idx_t estimated_cardinality);

  static Types KeyTypes(std::span<const BoundOrderByNode> orders);
  static std::vector<OrderModifiers> KeyModifiers(
    std::span<const BoundOrderByNode> orders);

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
  virtual SinkNextBatchType NextBatch(ExecutionContext& context,
                                      OperatorSinkNextBatchInput& batch) const {
    return SinkNextBatchType::READY;
  }
  virtual SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                              OperatorSinkInput& input) const = 0;
  virtual SinkCombineResultType Combine(
    ExecutionContext& context, OperatorSinkCombineInput& input) const = 0;
  virtual SinkFinalizeType Finalize(
    ClientContext& client, OperatorSinkFinalizeInput& finalize) const = 0;
  virtual void Synchronize(ClientContext& client, const GlobalSinkState& source,
                           GlobalSinkState& target) const {}
  virtual ProgressData GetSinkProgress(
    const GlobalSinkState&, const ProgressData& source_progress) const {
    return source_progress;
  }

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  virtual std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const {
    return std::make_unique<LocalSourceState>();
  }
  virtual std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context, GlobalSinkState& sink) const = 0;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  virtual void SortColumnData(ExecutionContext& context, hash_t hash_bin,
                              OperatorSinkFinalizeInput& finalize) const;

  virtual void MaterializeColumnData(ExecutionContext&, idx_t,
                                     OperatorSourceInput&) const {}
  virtual HashGroupPtr GetColumnData(idx_t hash_bin,
                                     OperatorSourceInput& source) const = 0;
  virtual irs::TrackedVector<idx_t> GetPartitionBegins(
    idx_t hash_bin, OperatorSourceInput& source) const;

  struct SortedGroup {
    const Sort& sort;
    GlobalSinkState& sink;
    idx_t partition_keys;
  };
  virtual SortedGroup GetSortedGroup(idx_t, GlobalSinkState&) const {
    SDB_UNREACHABLE();
  }

  // The chunk and row counts of the hash groups.
  struct ChunkRow {
    idx_t chunks = 0;
    idx_t count = 0;
  };
  using ChunkRows = std::vector<ChunkRow>;
  virtual const ChunkRows& GetChunkRows(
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
  // Key columns that must be computed
  std::vector<std::unique_ptr<Expression>> sort_exprs;

 protected:
  void AddSortColumns(std::vector<BoundOrderByNode>& orders);
  std::unique_ptr<Sort> CreateSort(
    ClientContext& client, const std::vector<BoundOrderByNode>& orders) const;
};

}  // namespace duckdb
