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

#include "iresearch/function/window/window_shared_expressions.hpp"

#include "iresearch/execution/expression_executor.hpp"

namespace duckdb {

column_t WindowSharedExpressions::RegisterExpr(
  const std::unique_ptr<Expression>& expr, Shared& shared) {
  if (!expr) {
    return DConstants::INVALID_INDEX;
  }

  const column_t column = shared.expressions.size();
  // We need to make separate columns for volatile arguments
  if (!expr->IsVolatile()) {
    const auto [entry, inserted] =
      shared.columns.try_emplace(ExpressionKey(*expr), column);
    if (!inserted) {
      return entry->second;
    }
  }
  shared.expressions.emplace_back(*expr);
  return column;
}

void WindowSharedExpressions::PrepareExecutors(const Shared& shared,
                                               ExpressionExecutor& exec,
                                               DataChunk& chunk) {
  std::vector<LogicalType> types;
  types.reserve(shared.expressions.size());
  for (const Expression& expr : shared.expressions) {
    exec.AddExpression(expr);
    types.emplace_back(expr.GetReturnType());
  }

  if (!types.empty()) {
    chunk.Initialize(exec.GetAllocator(), types);
  }
}

}  // namespace duckdb
