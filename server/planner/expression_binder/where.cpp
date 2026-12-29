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

#include "server/planner/expression_binder/where.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/planner/expression_binder/column_alias.hpp"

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
        expr, depth, ERRCODE_SYNTAX_ERROR,
        "WHERE clause cannot contain DEFAULT clause");
    case ExpressionClass::WINDOW:
      return BindUnsupportedExpression(
        expr, depth, ERRCODE_WINDOWING_ERROR,
        "WHERE clause cannot contain window functions!");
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
         column_alias_binder->DoesColumnAliasExist(binder, colref);
}

}  // namespace duckdb
