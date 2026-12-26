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

#include "iresearch/execution/operator/projection/physical_projection.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class ProjectionState : public OperatorState {
 public:
  explicit ProjectionState(
    ExecutionContext& context,
    const std::vector<std::unique_ptr<Expression>>& expressions)
    : executor(context.client, expressions) {}

  ExpressionExecutor executor;

 public:
  void Finalize(const PhysicalOperator& op,
                ExecutionContext& context) override {
    context.thread.profiler.Flush(op);
  }

  bool SupportsReuse() const override { return true; }
};

PhysicalProjection::PhysicalProjection(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> select_list,
  idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::PROJECTION,
                     std::move(types), estimated_cardinality),
    select_list(std::move(select_list)) {}

void PhysicalProjection::InitializeOutputChunk(Allocator& allocator,
                                               DataChunk& chunk) const {
  for (auto& expression : select_list) {
    if (expression->GetExpressionClass() != ExpressionClass::BOUND_REF) {
      PhysicalOperator::InitializeOutputChunk(allocator, chunk);
      return;
    }
  }
  chunk.InitializeEmpty(types);
}

OperatorResultType PhysicalProjection::Execute(ExecutionContext& context,
                                               DataChunk& input,
                                               DataChunk& chunk,
                                               GlobalOperatorState& gstate,
                                               OperatorState& state_p) const {
  auto& state = downCast<ProjectionState>(state_p);
  state.executor.Execute(input, chunk);
  return OperatorResultType::NEED_MORE_INPUT;
}

std::unique_ptr<OperatorState> PhysicalProjection::GetOperatorState(
  ExecutionContext& context) const {
  return std::make_unique<ProjectionState>(context, select_list);
}

bool PhysicalProjection::ParallelOperator() const {
  for (auto& expression : select_list) {
    if (expression->RequiresOrderedExecution()) {
      return false;
    }
  }
  return true;
}

InsertionOrderPreservingMap<std::string> PhysicalProjection::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["__projections__"] =
    absl::StrJoin(select_list, "\n", ExpressionNameFormatter());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
