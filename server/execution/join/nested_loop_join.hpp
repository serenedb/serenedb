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

#include "server/execution/join/comparison_join.hpp"

namespace duckdb {

//! PhysicalNestedLoopJoin represents a nested loop join between two tables
class PhysicalNestedLoopJoin : public PhysicalComparisonJoin {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::NESTED_LOOP_JOIN;

 public:
  PhysicalNestedLoopJoin(PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
                         PhysicalOperator& left, PhysicalOperator& right,
                         std::vector<JoinCondition> cond, JoinType join_type,
                         idx_t estimated_cardinality,
                         std::unique_ptr<JoinFilterPushdownInfo> pushdown_info);
  PhysicalNestedLoopJoin(PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
                         PhysicalOperator& left, PhysicalOperator& right,
                         std::vector<JoinCondition> cond, JoinType join_type,
                         idx_t estimated_cardinality)
    : PhysicalNestedLoopJoin(physical_plan, op, left, right, std::move(cond),
                             join_type, estimated_cardinality, nullptr) {}

 public:
  // Operator Interface
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;

  bool ParallelOperator() const override { return true; }

 protected:
  // CachingOperator Interface
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const override;

 public:
  // Source interface
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return PropagatesBuildSide(join_type); }
  bool ParallelSource() const override { return true; }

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

  static bool IsSupported(std::span<const JoinCondition> conditions,
                          JoinType join_type);

 public:
  //! Returns a list of the types of the join conditions
  std::vector<LogicalType> GetJoinTypes() const;

 private:
  std::vector<idx_t> mark_projection_map;
  bool track_unknown;

 private:
  // resolve joins that output max N elements (SEMI, ANTI, MARK)
  void ResolveSimpleJoin(ExecutionContext& context, DataChunk& input,
                         DataChunk& chunk, OperatorState& state) const;
  // resolve joins that can potentially output N*M elements (INNER, LEFT, FULL)
  OperatorResultType ResolveComplexJoin(ExecutionContext& context,
                                        DataChunk& input, DataChunk& chunk,
                                        OperatorState& state) const;
};

}  // namespace duckdb
