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

#include "server/execution/join/comparison_join.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

//! PhysicalAsOfJoin represents an as-of join between two tables
class PhysicalAsOfJoin : public PhysicalComparisonJoin {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::ASOF_JOIN;

 public:
  PhysicalAsOfJoin(PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
                   PhysicalOperator& left, PhysicalOperator& right,
                   std::vector<column_t> lhs_partition_cols,
                   std::vector<column_t> rhs_partition_cols);

  std::vector<LogicalType> join_key_types;
  std::vector<column_t> null_sensitive;
  ExpressionType comparison_type{ExpressionType::INVALID};

  // Equalities
  std::vector<std::unique_ptr<Expression>> lhs_partitions;
  std::vector<std::unique_ptr<Expression>> rhs_partitions;

  // Inequality Only
  std::vector<BoundOrderByNode> lhs_orders;
  std::vector<BoundOrderByNode> rhs_orders;

  // Projection mappings
  std::vector<idx_t> right_projection_map;

  //! The partitions over which the children are grouped (if any)
  std::vector<OperatorPartitionInfo> partition_infos;
  //! RequiredPartitionInfo doesn't get passed the global sink state...
  mutable size_t child = 1;

 protected:
  // CachingOperator Interface
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& lstate_p) const override {
    return OperatorResultType::FINISHED;
  }

 public:
  // Source interface
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
  bool ParallelSource() const override { return true; }
  bool HasSourceTasks() const override { return true; }

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate_p) const override;

 public:
  // Sink Interface
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  OperatorPartitionInfo RequiredPartitionInfo() const override;
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& input) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override {
    child = 1;
    BuildSinkBothPipelines(current, meta_pipeline, "AsOf joins");
  }
};

}  // namespace duckdb
