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

#include "iresearch/execution/operator/join/physical_join.hpp"

namespace duckdb {

//! PhysicalBlockwiseNLJoin represents a nested loop join between two tables on
//! arbitrary expressions. This is different from the PhysicalNestedLoopJoin in
//! that it does not require expressions to be comparisons between the LHS and
//! the RHS.
class PhysicalBlockwiseNLJoin : public PhysicalJoin {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::BLOCKWISE_NL_JOIN;

 public:
  PhysicalBlockwiseNLJoin(PhysicalPlan& physical_plan, LogicalOperator& op,
                          PhysicalOperator& left, PhysicalOperator& right,
                          std::unique_ptr<Expression> condition,
                          JoinType join_type, idx_t estimated_cardinality);

  std::unique_ptr<Expression> condition;

 public:
  // Operator Interface
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;

  bool ParallelOperator() const override { return true; }

 protected:
  // CachingOperatorState Interface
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
  // Sink interface
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
