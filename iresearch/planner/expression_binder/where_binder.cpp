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

#include "iresearch/planner/expression_binder/where_binder.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression_binder/column_alias_binder.hpp"

namespace duckdb {

WhereBinder::WhereBinder(Binder& binder, ClientContext& context,
                         optional_ptr<ColumnAliasBinder> column_alias_binder)
  : ExpressionBinder(binder, context),
    column_alias_binder(column_alias_binder) {
  target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult WhereBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::DEFAULT:
      return BindUnsupportedExpression(
        expr, depth, "WHERE clause cannot contain DEFAULT clause");
    case ExpressionClass::WINDOW:
      return BindUnsupportedExpression(
        expr, depth, "WHERE clause cannot contain window functions!",
        "WINDOWING_ERROR");
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string WhereBinder::UnsupportedAggregateMessage() {
  return "WHERE clause cannot contain aggregates!";
}

bool WhereBinder::TryResolveAliasReference(
  ColumnRefExpression& colref, idx_t depth, bool root_expression,
  BindResult& result, std::unique_ptr<ParsedExpression>& expr_ptr) {
  if (!column_alias_binder) {
    return false;
  }
  return column_alias_binder->BindAlias(*this, expr_ptr, depth, root_expression,
                                        result);
}

bool WhereBinder::ClaimsAlias(ColumnRefExpression& colref) {
  return column_alias_binder &&
         column_alias_binder->DoesColumnAliasExist(colref);
}

}  // namespace duckdb
