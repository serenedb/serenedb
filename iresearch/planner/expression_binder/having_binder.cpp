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

#include "iresearch/planner/expression_binder/having_binder.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"

namespace duckdb {

HavingBinder::HavingBinder(Binder& binder, ClientContext& context,
                           BoundSelectNode& node,
                           AggregateHandling aggregate_handling)
  : BaseSelectBinder(binder, context, node),
    column_alias_binder(node.bind_state),
    aggregate_handling(aggregate_handling) {
  target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult HavingBinder::BindColumnRef(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  // Keep the original column name to return a meaningful error message.
  auto col_ref = expr_ptr->Cast<ColumnRefExpression>();
  const auto& column_name = col_ref.GetColumnName();

  if (auto parameter =
        ColumnQualifier(binder, lambda_bindings).LambdaParameter(col_ref)) {
    return BindExpression(parameter, depth);
  }
  auto& names = col_ref.ColumnNames();
  if (binder.macro_binding && col_ref.IsQualified() &&
      names[names.size() - 2] == binder.macro_binding->GetAlias()) {
    return ExpressionBinder::BindExpression(expr_ptr, depth);
  }

  // Bind the alias.
  BindResult alias_result;
  auto found_alias = !binder.KnowsFurtherOut(col_ref) &&
                     column_alias_binder.BindAlias(
                       *this, expr_ptr, depth, root_expression, alias_result);
  if (found_alias) {
    if (depth > 0) {
      throw BinderException(
        "Having clause cannot reference alias %s in correlated subquery",
        column_name);
    }
    return alias_result;
  }

  if (aggregate_handling != AggregateHandling::FORCE_AGGREGATES) {
    // the name is not a group of this query, but it may belong to an enclosing
    // one
    ErrorData local_error;
    if (CreateColumnQualifier()->QualifyColumnName(col_ref, local_error) ||
        !local_error.HasError()) {
      local_error = ErrorData(
        ExceptionType::BINDER,
        absl::StrCat("column ", SQLQuotedIdentifier::ToString(column_name),
                     " must appear in the GROUP BY clause or be used in an "
                     "aggregate function"));
    }
    auto result = BindInEnclosingScope(expr_ptr->Cast<ColumnRefExpression>(),
                                       depth, expr_ptr, std::move(local_error));
    if (auto keyword = KeywordFunction(col_ref); keyword && result.HasError()) {
      return BindExpression(keyword, depth);
    }
    return result;
  }

  if (depth > 0) {
    throw BinderException(
      "Having clause cannot reference column %s in correlated subquery and "
      "group by all",
      column_name);
  }

  auto expr =
    duckdb::BaseSelectBinder::BindColumnRef(expr_ptr, depth, root_expression);
  if (expr.HasError()) {
    return expr;
  }

  // Return a GROUP BY column reference expression.
  auto return_type = expr.expression->GetReturnType();
  auto group_idx = ColumnBinding::PushExpression(node.groups.group_expressions,
                                                 std::move(expr.expression));
  auto column_binding = ColumnBinding(node.group_index, group_idx);
  auto group_ref =
    std::make_unique<BoundColumnRefExpression>(return_type, column_binding);
  return BindResult(std::move(group_ref));
}

BindResult HavingBinder::BindWindowExpression(WindowExpression& expr,
                                              idx_t depth) {
  throw BinderException::Unsupported(
    expr, "HAVING clause cannot contain window functions!");
}

std::unique_ptr<ColumnQualifier> HavingBinder::CreateColumnQualifier() {
  return std::make_unique<ColumnQualifier>(binder, lambda_bindings, nullptr,
                                           *this);
}

void ExpressionBinder::QualifyColumnNames(
  HavingBinder& having_binder, std::unique_ptr<ParsedExpression>& expr) {
  ColumnQualifier qualifier(having_binder.binder, having_binder.lambda_bindings,
                            nullptr, having_binder);
  qualifier.report_errors = false;
  std::vector<identifier_set_t> lambda_params;
  qualifier.QualifyColumnNames(expr, lambda_params);
}

bool HavingBinder::ClaimsAlias(ColumnRefExpression& colref) {
  return column_alias_binder.DoesColumnAliasExist(colref);
}

}  // namespace duckdb
