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
  auto pexpr = expr.get();
  if (!pexpr) {
    return DConstants::INVALID_INDEX;
  }

  // We need to make separate columns for volatile arguments
  const auto is_volatile = expr->IsVolatile();
  auto i = shared.columns.find(*pexpr);
  if (i != shared.columns.end() && !is_volatile) {
    return i->second.front();
  }

  // New column, find maximum column number
  column_t result = shared.size++;
  shared.columns[*pexpr].emplace_back(result);

  return result;
}

std::vector<optional_ptr<const Expression>>
WindowSharedExpressions::GetSortedExpressions(Shared& shared) {
  std::vector<optional_ptr<const Expression>> sorted(shared.size);
  for (auto& col : shared.columns) {
    auto& expr = col.first.get();
    for (auto col_idx : col.second) {
      sorted[col_idx] = &expr;
    }
  }

  return sorted;
}
void WindowSharedExpressions::PrepareExecutors(Shared& shared,
                                               ExpressionExecutor& exec,
                                               DataChunk& chunk) {
  const auto sorted = GetSortedExpressions(shared);
  std::vector<LogicalType> types;
  for (auto expr : sorted) {
    exec.AddExpression(*expr);
    types.emplace_back(expr->GetReturnType());
  }

  if (!types.empty()) {
    chunk.Initialize(exec.GetAllocator(), types);
  }
}

}  // namespace duckdb
