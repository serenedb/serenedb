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
#include "server/planner/expression/expression.hpp"
#include "server/planner/result_modifier.hpp"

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
                         idx_t estimated_cardinality, bool parallel)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::STREAMING_LIMIT,
                       std::move(types), estimated_cardinality),
      limit_val(std::move(limit_val_p)),
      offset_val(std::move(offset_val_p)),
      parallel(parallel) {}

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

  OrderPreservationType OperatorOrder() const override {
    return OrderPreservationType::FIXED_ORDER;
  }
  bool ParallelOperator() const override { return parallel; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }
  PipelineSourceConsumption GetSourceConsumption() const override {
    return PipelineSourceConsumption::MAY_STOP_EARLY;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
