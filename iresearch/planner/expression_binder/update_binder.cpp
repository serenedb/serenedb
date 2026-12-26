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

#include "iresearch/planner/expression_binder/update_binder.hpp"

namespace duckdb {

UpdateBinder::UpdateBinder(Binder& binder, ClientContext& context)
  : ExpressionBinder(binder, context) {}

BindResult UpdateBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::WINDOW:
      return BindResult(BinderException::Unsupported(
        expr, "window functions are not allowed in UPDATE"));
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string UpdateBinder::UnsupportedAggregateMessage() {
  return "aggregate functions are not allowed in UPDATE";
}

}  // namespace duckdb
