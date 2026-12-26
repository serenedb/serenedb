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

#include "iresearch/planner/expression_binder/table_function_binder.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

TableFunctionBinder::TableFunctionBinder(Binder& binder, ClientContext& context,
                                         std::string table_function_name_p,
                                         std::string clause_p,
                                         bool identifiers_are_strings_p)
  : ExpressionBinder(binder, context),
    table_function_name(std::move(table_function_name_p)),
    clause(std::move(clause_p)),
    identifiers_are_strings(identifiers_are_strings_p),
    names_are_values(identifiers_are_strings_p) {}

BindResult TableFunctionBinder::BindLambdaReference(LambdaRefExpression& expr,
                                                    idx_t depth) {
  D_ASSERT(lambda_bindings && expr.LambdaIndex() < lambda_bindings->size());
  auto& lambda_ref = downCast<LambdaRefExpression>(expr);
  return (*lambda_bindings)[expr.LambdaIndex()].Bind(lambda_ref, depth);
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
    throw ParameterNotResolvedException();
  }

  auto query_location = col_ref.GetQueryLocation();
  auto keyword =
    accept_sql_value_functions ? KeywordFunction(col_ref) : nullptr;
  auto column_names = col_ref.ColumnNames();
  auto result_name =
    absl::StrJoin(column_names, ".", IdentifierNameFormatter());
  ErrorData not_a_parameter(ExceptionType::BINDER,
                            absl::StrCat("Referenced column \"", result_name,
                                         "\" not found in FROM clause!"));
  if (!table_function_name.empty()) {
    if (!BindInEnclosingScope(col_ref, depth, expr_ptr, not_a_parameter)
           .HasError()) {
      // it is a lateral join parameter - this is not supported in this type of
      // table function
      throw BinderException(query_location,
                            "Table function \"%s\" does not support lateral "
                            "join column parameters - cannot use "
                            "column \"%s\" in this context.\nThe function only "
                            "supports literals as parameters.",
                            table_function_name, result_name);
    }
  }

  if (keyword) {
    return BindExpression(keyword, depth, root_expression);
  }

  if (table_function_name.empty()) {
    // a COLUMNS expression: an enclosing scope may still own the name
    auto result = BindInEnclosingScope(col_ref, depth, expr_ptr,
                                       std::move(not_a_parameter));
    if (!result.HasError()) {
      return result;
    }
    throw BinderException(query_location,
                          "Failed to bind \"%s\" - COLUMNS expression can only "
                          "contain lambda parameters",
                          result_name);
  }

  if (names_are_values) {
    return BindResult(
      std::make_unique<BoundConstantExpression>(Value(std::move(result_name))));
  }
  if (identifiers_are_strings) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(clause, " take names as they are, \"", result_name,
                            "\" cannot be part of an expression"),
                    CURSOR_POS(query_location.CursorPosition()),
                    ERR_HINT("Compute the value in the query of the COPY and "
                             "use the name of its column."));
  }
  throw BinderException(query_location,
                        "Referenced column \"%s\" not found in FROM clause!",
                        result_name);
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
      throw BinderException(absl::StrCat(clause, " cannot contain subqueries"));
    case ExpressionClass::DEFAULT:
      return BindResult(absl::StrCat(clause, " cannot contain DEFAULT clause"));
    case ExpressionClass::WINDOW:
      return BindResult(
        absl::StrCat(clause, " cannot contain window functions!"));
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
