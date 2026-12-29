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

#include "server/planner/expression_binder/table_function.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

TableFunctionBinder::TableFunctionBinder(Binder& binder, ClientContext& context,
                                         std::string table_function_name_p,
                                         std::string clause_p,
                                         bool identifiers_are_strings_p)
  : ExpressionBinder(binder, context),
    identifiers_are_strings(identifiers_are_strings_p),
    names_are_values(identifiers_are_strings_p),
    table_function_name(std::move(table_function_name_p)),
    clause(std::move(clause_p)) {}

BindResult TableFunctionBinder::BindLambdaReference(LambdaRefExpression& expr,
                                                    idx_t depth) {
  D_ASSERT(lambda_bindings && expr.LambdaIndex() < lambda_bindings->size());
  return (*lambda_bindings)[expr.LambdaIndex()].Bind(expr, depth);
}

BindResult TableFunctionBinder::BindColumnReference(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& col_ref = downCast<ColumnRefExpression>(*expr_ptr);
  if (auto parameter =
        ColumnQualifier(binder, lambda_bindings).LambdaParameter(col_ref)) {
    return BindExpression(parameter, depth, root_expression);
  }
  if (binder.macro_binding &&
      (!col_ref.IsQualified() ||
       col_ref.ColumnNames()[0].StartsWith(DummyBinding::DUMMY_NAME)) &&
      binder.macro_binding->FindParameter(col_ref,
                                          col_ref.ColumnNames().size() - 1)) {
    throw irs::ParameterNotResolved{};
  }

  auto query_location = col_ref.GetQueryLocation();
  auto keyword =
    accept_sql_value_functions ? KeywordFunction(col_ref) : nullptr;
  auto column_names = col_ref.ColumnNames();
  auto result_name =
    absl::StrJoin(column_names, ".", IdentifierNameFormatter());
  const auto in_enclosing_scope = [&] {
    return BindInEnclosingScope(
      col_ref, depth, expr_ptr,
      {.error = std::make_unique<irs::pg::SqlErrorData>(
         SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("Referenced column \"", result_name,
                                "\" not found in FROM clause!")))});
  };
  if (!table_function_name.empty()) {
    if (!in_enclosing_scope().HasError()) {
      // it is a lateral join parameter - this is not supported in this type of
      // table function
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Table function \"", table_function_name,
                              "\" does not support lateral join column "
                              "parameters - cannot use column \"",
                              result_name,
                              "\" in this context.\nThe function only supports "
                              "literals as parameters."),
                      CURSOR_POS(query_location));
    }
  }

  if (keyword) {
    return BindExpression(keyword, depth, root_expression);
  }

  if (table_function_name.empty()) {
    // a COLUMNS expression: an enclosing scope may still own the name
    auto result = in_enclosing_scope();
    if (!result.HasError()) {
      return result;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Failed to bind \"", result_name,
              "\" - COLUMNS expression can only contain lambda parameters"),
      CURSOR_POS(query_location));
  }

  if (names_are_values) {
    return BindResult(
      std::make_unique<BoundConstantExpression>(Value(std::move(result_name))));
  }
  if (identifiers_are_strings) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(clause, " take names as they are, \"", result_name,
                            "\" cannot be part of an expression"),
                    CURSOR_POS(query_location),
                    ERR_HINT("Compute the value in the query of the COPY and "
                             "use the name of its column."));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                  ERR_MSG("Referenced column \"", result_name,
                          "\" not found in FROM clause!"),
                  CURSOR_POS(query_location));
}

BindResult TableFunctionBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::LAMBDA_REF:
      return BindLambdaReference(downCast<LambdaRefExpression>(expr), depth);
    case ExpressionClass::COLUMN_REF:
      return BindColumnReference(expr_ptr, depth, root_expression);
    case ExpressionClass::SUBQUERY:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(clause, " cannot contain subqueries"),
                      CURSOR_POS(expr));
    case ExpressionClass::DEFAULT:
      return BIND_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG(clause, " cannot contain DEFAULT clause"),
                        CURSOR_POS(expr));
    case ExpressionClass::WINDOW:
      return BIND_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
                        ERR_MSG(clause, " cannot contain window functions!"),
                        CURSOR_POS(expr));
    default:
      break;
  }
  const auto saved = names_are_values;
  const absl::Cleanup restore = [&] { names_are_values = saved; };
  names_are_values = [&] {
    if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
      return false;
    }
    const auto& name = downCast<FunctionExpression>(expr).FunctionName();
    return name == "struct_pack" ||
           (saved && (name == "row" || name == "list_value" || name == "map"));
  }();
  return ExpressionBinder::BindExpression(expr_ptr, depth);
}

std::string TableFunctionBinder::UnsupportedAggregateMessage() {
  return absl::StrCat(clause, " cannot contain aggregates!");
}

}  // namespace duckdb
