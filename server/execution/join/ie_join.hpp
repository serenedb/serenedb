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

#include "server/execution/join/range_join.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

//! PhysicalIEJoin represents a two inequality range join between
//! two tables
class PhysicalIEJoin : public PhysicalRangeJoin {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::IE_JOIN;

 public:
  PhysicalIEJoin(PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
                 PhysicalOperator& left, PhysicalOperator& right,
                 std::vector<JoinCondition> cond, JoinType join_type,
                 idx_t estimated_cardinality,
                 std::unique_ptr<JoinFilterPushdownInfo> pushdown_info);
  PhysicalIEJoin(PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
                 PhysicalOperator& left, PhysicalOperator& right,
                 std::vector<JoinCondition> cond, JoinType join_type,
                 idx_t estimated_cardinality)
    : PhysicalIEJoin(physical_plan, op, left, right, std::move(cond), join_type,
                     estimated_cardinality, nullptr) {}

  std::vector<LogicalType> join_key_types;
  std::vector<BoundOrderByNode> lhs_orders;
  std::vector<BoundOrderByNode> rhs_orders;

 public:
  // CachingOperator Interface
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const override {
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
    BuildSinkBothPipelines(current, meta_pipeline, "IEJoins");
  }
};

}  // namespace duckdb
