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

#include "server/planner/expression_binder/insert.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/expression/default.hpp"

namespace duckdb {

InsertBinder::InsertBinder(Binder& binder, ClientContext& context)
  : ExpressionBinder(binder, context) {}

BindResult InsertBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::DEFAULT:
      return BIND_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("DEFAULT is not allowed here!"),
                        CURSOR_POS(expr));
    case ExpressionClass::WINDOW:
      return BIND_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("INSERT statement cannot contain window functions!"),
        CURSOR_POS(expr));
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string InsertBinder::UnsupportedAggregateMessage() {
  return "INSERT statement cannot contain aggregates!";
}

}  // namespace duckdb
