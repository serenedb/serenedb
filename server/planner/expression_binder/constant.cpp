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

#include "server/planner/expression_binder/constant.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/keyword_reference.hpp"

namespace duckdb {

ConstantBinder::ConstantBinder(Binder& binder, ClientContext& context,
                               std::string clause, int column_errcode,
                               int subquery_errcode)
  : ExpressionBinder(binder, context),
    clause(std::move(clause)),
    column_errcode(column_errcode),
    subquery_errcode(subquery_errcode) {}

BindResult ConstantBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& colref = downCast<ColumnRefExpression>(expr);
      if (IsArgumentReference(colref)) {
        return ExpressionBinder::BindExpression(expr_ptr, depth,
                                                root_expression);
      }
      if (auto keyword = KeywordFunction(colref)) {
        expr_ptr = std::move(keyword);
        return BindExpression(expr_ptr, depth, root_expression);
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG(clause, " cannot contain column names"),
                      CURSOR_POS(expr));
    }
    case ExpressionClass::SUBQUERY:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG(clause, " cannot contain subqueries"),
                      CURSOR_POS(expr));
    case ExpressionClass::DEFAULT:
      return BindUnsupportedExpression(
        expr, depth, ERRCODE_SYNTAX_ERROR,
        absl::StrCat(clause, " cannot contain DEFAULT clause"));
    case ExpressionClass::WINDOW:
      return BindUnsupportedExpression(
        expr, depth, ERRCODE_WINDOWING_ERROR,
        absl::StrCat(clause, " cannot contain window functions!"));
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string ConstantBinder::UnsupportedAggregateMessage() {
  return absl::StrCat(clause, " cannot contain aggregates!");
}

}  // namespace duckdb
