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

#include "server/execution/projection/projection.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/thread_context.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

void PhysicalProjection::SetGroupKey(PhysicalOperator& plan,
                                     const Expression& key, bool is_key) {
  auto column = downCast<BoundReferenceExpression>(key).Index();
  for (std::reference_wrapper<PhysicalOperator> node = plan;
       node.get().type == TYPE; node = node.get().children[0].get()) {
    auto& expr = *downCast<PhysicalProjection>(node.get()).select_list[column];
    if (expr.GetExpressionType() != ExpressionType::BOUND_REF) {
      expr.SetGroupKey(is_key);
      return;
    }
    column = downCast<BoundReferenceExpression>(expr).Index();
  }
}

class ProjectionState : public OperatorState {
 public:
  explicit ProjectionState(
    ExecutionContext& context,
    std::span<const std::unique_ptr<Expression>> expressions)
    : executor(context.client, expressions) {}

  ExpressionExecutor executor;

 public:
  void Finalize(const PhysicalOperator& op,
                ExecutionContext& context) override {
    context.thread.profiler.Flush(op);
  }

  bool SupportsReuse() const override { return true; }
};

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
