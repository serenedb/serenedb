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
  std::vector<bool> is_computed;
  is_computed.reserve(select_list.size());
  for (const auto& expression : select_list) {
    const auto expression_class = expression->GetExpressionClass();
    is_computed.push_back(expression_class != ExpressionClass::BOUND_REF &&
                          expression_class != ExpressionClass::BOUND_CONSTANT);
  }
  chunk.Initialize(allocator, types, is_computed);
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
