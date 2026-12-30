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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/planner/column_qualifier.hpp"

namespace duckdb {

ConstantBinder::ConstantBinder(Binder& binder, ClientContext& context,
                               std::string clause)
  : ExpressionBinder(binder, context), clause(std::move(clause)) {}

BindResult ConstantBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& colref = downCast<ColumnRefExpression>(expr);
      if (auto parameter =
            ColumnQualifier(binder, lambda_bindings).LambdaParameter(colref)) {
        return BindExpression(parameter, depth, root_expression);
      }
      if (colref.IsMacroArgument()) {
        return ExpressionBinder::BindExpression(expr_ptr, depth,
                                                root_expression);
      }
      if (auto keyword = KeywordFunction(colref)) {
        expr_ptr = std::move(keyword);
        return BindExpression(expr_ptr, depth, root_expression);
      }
      throw BinderException::Unsupported(
        expr, absl::StrCat(clause, " cannot contain column names"));
    }
    case ExpressionClass::SUBQUERY:
      throw BinderException(absl::StrCat(clause, " cannot contain subqueries"));
    case ExpressionClass::DEFAULT:
      return BindUnsupportedExpression(
        expr, depth, absl::StrCat(clause, " cannot contain DEFAULT clause"));
    case ExpressionClass::WINDOW:
      return BindUnsupportedExpression(
        expr, depth, absl::StrCat(clause, " cannot contain window functions!"));
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string ConstantBinder::UnsupportedAggregateMessage() {
  return absl::StrCat(clause, " cannot contain aggregates!");
}

}  // namespace duckdb
