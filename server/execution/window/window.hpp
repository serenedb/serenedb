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

#include "server/execution/operator.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

//! PhysicalWindow implements window functions
//! It assumes that all functions have a common partitioning and ordering
class PhysicalWindow : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::WINDOW;

 public:
  PhysicalWindow(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
                 std::vector<std::unique_ptr<Expression>> select_list,
                 idx_t estimated_cardinality, std::vector<column_t> partitions);
  PhysicalWindow(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
                 std::vector<std::unique_ptr<Expression>> select_list,
                 idx_t estimated_cardinality);

  //! The projection list of the WINDOW statement (may contain aggregates)
  std::vector<std::unique_ptr<Expression>> select_list;
  //! The window expression with the order clause
  idx_t order_idx;
  //! Whether or not the window is order dependent (only true if ANY window
  //! function contains neither an order nor a partition clause)
  bool is_order_dependent;
  //! The partitions over which this is grouped, or the batches of the input (if
  //! any)
  OperatorPartitionInfo partition_info;

 public:
  // Source interface
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;

  bool IsSource() const override { return true; }
  bool ParallelSource() const override { return true; }
  bool HasSourceTasks() const override { return true; }

  bool SupportsPartitioning(
    const OperatorPartitionInfo& partition_info) const override;
  OrderPreservationType SourceOrder() const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate_p) const override;

 public:
  // Sink interface
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& input) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  ProgressData GetSinkProgress(ClientContext& context, GlobalSinkState& gstate,
                               ProgressData source_progress) const override;

  OperatorPartitionInfo RequiredPartitionInfo() const override;

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return !is_order_dependent; }

  bool SinkOrderDependent() const override { return is_order_dependent; }

 public:
  idx_t MaxThreads(ClientContext& context);

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
