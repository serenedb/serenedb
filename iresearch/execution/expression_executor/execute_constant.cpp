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

#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundConstantExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ExpressionState>(expr, root);
  result->Finalize();
  return result;
}

void ExpressionExecutor::Execute(const BoundConstantExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  D_ASSERT(expr.GetValue().type() == expr.GetReturnType());
  result.Reference(expr.GetValue(), count_t(count));
}

}  // namespace duckdb
