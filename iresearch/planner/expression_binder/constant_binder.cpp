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

#include "iresearch/planner/expression_binder/constant_binder.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/utils/down_cast.hpp"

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
      if (IsArgumentReference(colref)) {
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
