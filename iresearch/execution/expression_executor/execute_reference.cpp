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

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundReferenceExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ExpressionState>(expr, root);
  result->Finalize();
  return result;
}

void ExpressionExecutor::Execute(const BoundReferenceExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  D_ASSERT(expr.Index() != DConstants::INVALID_INDEX);
  D_ASSERT(expr.Index() < chunk->ColumnCount());

  if (lazy_columns &&
      lazy_columns->Load(*chunk, expr.Index(), sel, count, result)) {
    return;
  }
  if (sel) {
    result.Slice(chunk->data[expr.Index()], *sel, count);
  } else {
    result.Reference(chunk->data[expr.Index()]);
  }
}

}  // namespace duckdb
