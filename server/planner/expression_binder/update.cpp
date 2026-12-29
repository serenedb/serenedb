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

#include "server/planner/expression_binder/update.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

UpdateBinder::UpdateBinder(Binder& binder, ClientContext& context)
  : ExpressionBinder(binder, context) {}

BindResult UpdateBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::WINDOW:
      return BIND_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("window functions are not allowed in UPDATE"),
                        CURSOR_POS(expr));
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string UpdateBinder::UnsupportedAggregateMessage() {
  return "aggregate functions are not allowed in UPDATE";
}

}  // namespace duckdb
