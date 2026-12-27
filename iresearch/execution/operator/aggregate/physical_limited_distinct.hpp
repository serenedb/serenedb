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

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

//! PhysicalLimitedDistinct implements DISTINCT ... LIMIT N or GROUP BY ...
//! LIMIT N using a hash table with early termination once enough distinct
//! groups are found.
class PhysicalLimitedDistinct : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::LIMITED_DISTINCT;

 public:
  PhysicalLimitedDistinct(PhysicalPlan& physical_plan,
                          std::vector<LogicalType> types,
                          std::vector<std::unique_ptr<Expression>> groups,
                          std::vector<std::unique_ptr<Expression>> aggregates,
                          idx_t limit, idx_t estimated_cardinality);

  //! The group-by columns
  std::vector<std::unique_ptr<Expression>> groups;
  //! The aggregate expressions (FIRST() for DISTINCT ON non-group cols; empty
  //! for plain DISTINCT)
  std::vector<std::unique_ptr<Expression>> aggregates;
  //! The types of the group columns
  std::vector<LogicalType> group_types;
  //! The maximum number of distinct groups to collect (includes offset,
  //! enforced by LIMIT on top)
  idx_t limit;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  void SourceFinished(ClientContext& context,
                      GlobalSourceState& gstate) const override;

  bool IsSource() const override { return true; }
  bool ParallelSource() const override { return false; }
  OrderPreservationType SourceOrder() const override {
    return OrderPreservationType::NO_ORDER;
  }

 public:
  // Sink interface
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

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }
  bool SinkOrderDependent() const override { return false; }
  PipelineSourceConsumption GetSourceConsumption() const override {
    return PipelineSourceConsumption::MAY_STOP_EARLY;
  }

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
