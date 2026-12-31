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

#include "server/planner/expression_binder/having.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/query_node/select.hpp"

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
  auto col_ref = downCast<ColumnRefExpression>(*expr_ptr);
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
  auto found_alias = column_alias_binder.BindAlias(
    *this, expr_ptr, depth, root_expression, alias_result);
  if (found_alias) {
    if (depth > 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Having clause cannot reference alias ",
                              SQLQuotedIdentifier::ToString(column_name),
                              " in correlated subquery"),
                      CURSOR_POS(col_ref));
    }
    return alias_result;
  }

  if (aggregate_handling != AggregateHandling::FORCE_AGGREGATES) {
    if (!node.groups.group_expressions.empty()) {
      const auto bound_columns = GetBoundColumns().size();
      auto value =
        BaseSelectBinder::BindColumnRef(expr_ptr, depth, root_expression);
      if (!value.HasError() && GetBoundColumns().size() == bound_columns) {
        return value;
      }
      TruncateBoundColumns(bound_columns);
    }
    // the name is not a group of this query, but it may belong to an enclosing
    // one
    ColumnError local_error{
      .error = std::make_unique<irs::pg::SqlErrorData>(SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_GROUPING_ERROR),
        ERR_MSG("column ", SQLQuotedIdentifier::ToString(column_name),
                " must appear in the GROUP BY clause or be used in an "
                "aggregate function")))};
    auto result = BindInEnclosingScope(downCast<ColumnRefExpression>(*expr_ptr),
                                       depth, expr_ptr, std::move(local_error));
    if (auto keyword = KeywordFunction(col_ref); keyword && result.HasError()) {
      return BindExpression(keyword, depth);
    }
    return result;
  }

  if (depth > 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Having clause cannot reference column ",
                            SQLQuotedIdentifier::ToString(column_name),
                            " in correlated subquery and group by all"),
                    CURSOR_POS(col_ref));
  }

  auto expr = ExpressionBinder::BindExpression(expr_ptr, depth);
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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
                  ERR_MSG("HAVING clause cannot contain window functions!"),
                  CURSOR_POS(expr));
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

}  // namespace duckdb
