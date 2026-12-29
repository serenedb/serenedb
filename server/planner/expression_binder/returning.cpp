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

#include "server/planner/expression_binder/returning.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/expression/default.hpp"

namespace duckdb {

ReturningBinder::ReturningBinder(Binder& binder, ClientContext& context)
  : ExpressionBinder(binder, context) {}

BindResult ReturningBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return BIND_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SUBQUERY is not supported in returning statements"),
        CURSOR_POS(expr));
    case ExpressionClass::BOUND_SUBQUERY:
      return BIND_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("BOUND SUBQUERY is not supported in returning statements"),
        CURSOR_POS(expr));
    case ExpressionClass::COLUMN_REF:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

}  // namespace duckdb
