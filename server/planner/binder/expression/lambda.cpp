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

#include "server/parser/expression/lambda.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/bind_context.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/lambdaref.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static idx_t GetLambdaParamCount(std::vector<DummyBinding>& lambda_bindings) {
  idx_t count = 0;
  for (auto& binding : lambda_bindings) {
    count += binding.GetColumnCount();
  }
  return count;
}

static idx_t GetLambdaParamIndex(
  std::vector<DummyBinding>& lambda_bindings,
  const BoundLambdaExpression& bound_lambda_expr,
  const BoundLambdaRefExpression& bound_lambda_ref_expr) {
  D_ASSERT(bound_lambda_ref_expr.LambdaIndex() < lambda_bindings.size());
  idx_t offset = 0;
  // count the remaining lambda parameters BEFORE the current lambda parameter,
  // as these will be in front of the current lambda parameter in the input
  // chunk
  for (idx_t i = bound_lambda_ref_expr.LambdaIndex() + 1;
       i < lambda_bindings.size(); i++) {
    offset += lambda_bindings[i].GetColumnCount();
  }
  offset +=
    lambda_bindings[bound_lambda_ref_expr.LambdaIndex()].GetColumnCount() -
    bound_lambda_ref_expr.Binding().column_index - 1;
  offset += bound_lambda_expr.ParameterCount();
  return offset;
}

BindResult ExpressionBinder::BindExpression(
  LambdaExpression& expr, idx_t depth,
  const std::vector<LogicalType>& function_child_types,
  optional_ptr<bind_lambda_function_t> bind_lambda_function,
  optional_ptr<BindLambdaContext> bind_lambda_context) {
  if (!bind_lambda_function) {
    return BIND_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("invalid lambda expression"), CURSOR_POS(expr));
  }

  // extract and verify lambda parameters to create dummy columns
  std::vector<LogicalType> column_types;
  std::vector<Identifier> column_names;
  std::vector<std::string> column_aliases;
  for (auto& column_ref : expr.ExtractColumnRefExpressions()) {
    column_names.emplace_back(column_ref.get().GetName());
    column_aliases.push_back(column_ref.get().ToString());
  }
  for (idx_t i = 0; i < column_names.size(); i++) {
    column_types.push_back((*bind_lambda_function)(
      context, function_child_types, i, bind_lambda_context));
  }

  // base table alias
  auto table_alias = absl::StrJoin(column_aliases, ", ");
  if (column_aliases.size() > 1) {
    table_alias = absl::StrCat("(", table_alias, ")");
  }

  // create a lambda binding and push it to the lambda bindings vector
  std::vector<DummyBinding> local_bindings;
  if (!lambda_bindings) {
    lambda_bindings = &local_bindings;
  }
  DummyBinding new_lambda_binding(column_types, column_names, table_alias);
  lambda_bindings->push_back(new_lambda_binding);
  absl::Cleanup pop_lambda_binding = [&] {
    lambda_bindings->pop_back();
    // successfully bound a subtree of nested lambdas, set this to nullptr in
    // case other parts of the query also contain lambdas
    if (lambda_bindings->empty()) {
      lambda_bindings = nullptr;
    }
  };

  auto result = Bind(expr.RightMutable(), depth);
  std::move(pop_lambda_binding).Invoke();

  if (result.HasError()) {
    irs::ThrowSqlError(std::move(*result.error));
  }

  auto bound_lambda = std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(result.expression),
    column_names.size());
  bound_lambda->SetParameterNames(std::move(column_names));
  return BindResult(std::move(bound_lambda));
}

void ExpressionBinder::TransformCapturedLambdaColumn(
  std::unique_ptr<Expression>& original,
  std::unique_ptr<Expression>& replacement,
  BoundLambdaExpression& bound_lambda_expr,
  const optional_ptr<bind_lambda_function_t> bind_lambda_function,
  const optional_ptr<BindLambdaContext> bind_lambda_context,
  const std::vector<LogicalType>& function_child_types) {
  // check if the original expression is a lambda parameter
  if (original->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
    auto& bound_lambda_ref = downCast<BoundLambdaRefExpression>(*original);
    auto alias = bound_lambda_ref.GetAlias();

    // refers to a lambda parameter outside the current lambda function
    // so the lambda parameter will be inside the lambda_bindings
    if (lambda_bindings &&
        bound_lambda_ref.LambdaIndex() != lambda_bindings->size()) {
      auto& binding = (*lambda_bindings)[bound_lambda_ref.LambdaIndex()];
      auto& column_names = binding.GetColumnNames();
      auto& column_types = binding.GetColumnTypes();
      D_ASSERT(column_names.size() == column_types.size());

      // find the matching dummy column in the lambda binding
      for (idx_t column_idx = 0; column_idx < binding.GetColumnCount();
           column_idx++) {
        if (ProjectionIndex(column_idx) ==
            bound_lambda_ref.Binding().column_index) {
          // now create the replacement
          auto index = GetLambdaParamIndex(*lambda_bindings, bound_lambda_expr,
                                           bound_lambda_ref);
          replacement = std::make_unique<BoundReferenceExpression>(
            column_names[column_idx], column_types[column_idx], index);
          return;
        }
      }

      // error resolving the lambda index
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to bind lambda parameter internally"));
    }
    // refers to a lambda parameter inside the current lambda function
    auto logical_type = (*bind_lambda_function)(
      context, function_child_types, bound_lambda_ref.Binding().column_index,
      bind_lambda_context);
    auto index = bound_lambda_expr.ParameterCount() -
                 bound_lambda_ref.Binding().column_index - 1;
    replacement =
      std::make_unique<BoundReferenceExpression>(alias, logical_type, index);
    return;
  }

  // this is not a lambda parameter, get the capture offset
  idx_t offset = 0;
  if (lambda_bindings) {
    offset += GetLambdaParamCount(*lambda_bindings);
  }
  offset += bound_lambda_expr.ParameterCount();
  offset += bound_lambda_expr.CapturesMutable().size();

  replacement = std::make_unique<BoundReferenceExpression>(
    original->GetAlias(), original->GetReturnType(), offset);
  bound_lambda_expr.CapturesMutable().push_back(std::move(original));
}

std::unique_ptr<Expression> ExpressionBinder::CaptureLambdaColumns(
  BoundLambdaExpression& bound_lambda_expr, Expression& expr,
  const optional_ptr<bind_lambda_function_t> bind_lambda_function,
  const optional_ptr<BindLambdaContext> bind_lambda_context,
  const std::vector<LogicalType>& function_child_types) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("subqueries in lambda expressions are not supported"),
      CURSOR_POS(expr));
  }

  // lambdas are bound depth-first, so an inner lambda has already had its own
  // columns captured by the time we get here - its captures are children of the
  // function it belongs to, which we do visit
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
    return nullptr;
  }

  // we do not need to replace anything, as these will be constant in the lambda
  // expression when executed by the expression executor
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }

  // these expression classes do not have children, transform them
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
      expr.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER ||
      expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      // Search for UNNEST.
      auto& column_binding = downCast<BoundColumnRefExpression>(expr).Binding();
      ThrowIfUnnestInLambda(column_binding);
    }

    auto original = expr.Copy();
    std::unique_ptr<Expression> replacement;
    TransformCapturedLambdaColumn(original, replacement, bound_lambda_expr,
                                  bind_lambda_function, bind_lambda_context,
                                  function_child_types);
    replacement->Verify();
    return replacement;
  }

  // recursively enumerate the children of the expression
  ExpressionIterator::EnumerateChildren(
    expr, [&](std::unique_ptr<Expression>& child) {
      auto replacement =
        CaptureLambdaColumns(bound_lambda_expr, *child, bind_lambda_function,
                             bind_lambda_context, function_child_types);
      if (replacement) {
        child = std::move(replacement);
      }
    });
  expr.Verify();
  return nullptr;
}

}  // namespace duckdb
