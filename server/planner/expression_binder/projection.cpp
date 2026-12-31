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

#include "server/planner/expression_binder/projection.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression/columnref.hpp"

namespace duckdb {

BindResult ProjectionBinder::BindColumnRef(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  if (in_child_projection) {
    return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
  in_child_projection = true;
  auto result = ExpressionBinder::BindExpression(expr_ptr, depth);
  in_child_projection = false;
  if (result.HasError()) {
    return result;
  }
  // we have successfully bound a column - push it into the projection and emit
  // a reference
  auto return_type = result.expression->GetReturnType();
  auto alias = result.expression->GetName();
  auto proj_col_idx = ColumnBinding::PushExpression(
    proj_expressions, std::move(result.expression));
  auto proj_ref = std::make_unique<BoundColumnRefExpression>(
    return_type, ColumnBinding(proj_index, proj_col_idx));
  proj_ref->SetAlias(std::move(alias));
  return BindResult(std::move(proj_ref));
}

BindResult ProjectionBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::DEFAULT:
      return BindUnsupportedExpression(
        expr, depth, ERRCODE_SYNTAX_ERROR,
        absl::StrCat(clause, " cannot contain DEFAULT clause"));
    case ExpressionClass::WINDOW:
      return BindUnsupportedExpression(
        expr, depth, ERRCODE_WINDOWING_ERROR,
        absl::StrCat(clause, " cannot contain window functions!"));
    case ExpressionClass::COLUMN_REF:
      if (auto parameter =
            ColumnQualifier(binder, lambda_bindings)
              .LambdaParameter(downCast<ColumnRefExpression>(expr))) {
        return BindExpression(parameter, depth, root_expression);
      }
      [[fallthrough]];
    case ExpressionClass::SUBQUERY:
      return BindColumnRef(expr_ptr, depth, root_expression);
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

}  // namespace duckdb
