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
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

class PhysicalStreamingLimit : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::STREAMING_LIMIT;

 public:
  PhysicalStreamingLimit(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types,
                         BoundLimitNode limit_val_p,
                         BoundLimitNode offset_val_p,
                         idx_t estimated_cardinality, bool parallel);

  BoundLimitNode limit_val;
  BoundLimitNode offset_val;
  bool parallel;

 public:
  // Operator interface
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalOperatorState> GetGlobalOperatorState(
    ClientContext& context) const override;
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  OrderPreservationType OperatorOrder() const override;
  bool ParallelOperator() const override;
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }
  PipelineSourceConsumption GetSourceConsumption() const override {
    return PipelineSourceConsumption::MAY_STOP_EARLY;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
