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

#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindPositionalReference(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth, bool root_expression) {
  auto& ref = downCast<PositionalReferenceExpression>(*expr);
  if (depth != 0) {
    throw InternalException(
      "Positional reference expression could not be bound");
  }
  // replace the positional reference with a column
  auto column = binder.bind_context.PositionToColumn(ref);
  expr = std::move(column);
  return BindExpression(expr, depth, root_expression);
}

}  // namespace duckdb
