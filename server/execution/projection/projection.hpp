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

#include <absl/algorithm/container.h>

#include "server/execution/operator.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class PhysicalProjection : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::PROJECTION;

 public:
  PhysicalProjection(PhysicalPlan& physical_plan,
                     std::vector<LogicalType> types,
                     std::vector<std::unique_ptr<Expression>> select_list,
                     idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::PROJECTION,
                       std::move(types), estimated_cardinality),
      select_list(std::move(select_list)) {}

  std::vector<std::unique_ptr<Expression>> select_list;

  //! The operator below the projections that [plan] starts with
  static PhysicalOperator& InputOf(PhysicalOperator& plan) {
    std::reference_wrapper<PhysicalOperator> input = plan;
    while (input.get().type == TYPE) {
      input = input.get().children[0];
    }
    return input;
  }

 public:
  void InitializeOutputChunk(Allocator& allocator,
                             DataChunk& chunk) const override;
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  bool ParallelOperator() const override;
  bool MapsRows() const override {
    return absl::c_none_of(select_list,
                           [](const auto& expr) { return expr->IsVolatile(); });
  }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
