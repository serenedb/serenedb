////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <iterator>
#include <utility>

#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/parser/expression/array_operator_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/regex_operator.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/pg/input_error.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"

namespace duckdb {
namespace {

constexpr size_t kMaxSpelledOutElements = 1024;

bool IsMembership(const ArrayOperatorExpression& expr) {
  return OperatorToExpressionType(expr.Operator()) ==
         (expr.Quantifier() == ArrayQuantifier::Any
            ? ExpressionType::COMPARE_EQUAL
            : ExpressionType::COMPARE_NOTEQUAL);
}

bool IsTheSameForEveryRow(const Expression& expression) {
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_LAMBDA_REF:
      return false;
    case ExpressionClass::BOUND_SUBQUERY:
      return !expression.Cast<BoundSubqueryExpression>().IsCorrelated();
    default:
      return ExpressionIterator::AllChild(expression, IsTheSameForEveryRow);
  }
}

bool ReadsElement(const Expression& expression, ColumnBinding element) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    return expression.Cast<BoundColumnRefExpression>().Binding() == element;
  }
  return ExpressionIterator::AnyChild(
    expression,
    [&](const Expression& child) { return ReadsElement(child, element); });
}

void ReplaceElement(std::unique_ptr<Expression>& expression,
                    ColumnBinding element, const Expression& replacement) {
  if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    if (ReadsElement(*expression, element)) {
      expression = replacement.Copy();
    }
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<Expression>& child) {
      ReplaceElement(child, element, replacement);
    });
}

void CaptureOperands(std::unique_ptr<Expression>& expression,
                     ColumnBinding element,
                     std::vector<std::unique_ptr<Expression>>& captures) {
  if (expression->IsFoldable()) {
    return;
  }
  if (!ReadsElement(*expression, element)) {
    auto reference = std::make_unique<BoundReferenceExpression>(
      Identifier{expression->ToString()}, expression->GetReturnType(),
      captures.size() + 1);
    captures.push_back(std::move(expression));
    expression = std::move(reference);
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<Expression>& child) {
      CaptureOperands(child, element, captures);
    });
}

std::unique_ptr<Expression> SpellOut(std::unique_ptr<Expression>& predicate,
                                     ColumnBinding element, const Value& array,
                                     const ArrayOperatorExpression& expr) {
  const bool is_any = expr.Quantifier() == ArrayQuantifier::Any;
  if (array.IsNull() || ListValue::GetChildren(array).empty()) {
    if (predicate->IsVolatile()) {
      return nullptr;
    }
    return std::make_unique<BoundConstantExpression>(
      array.IsNull() ? Value{LogicalType::BOOLEAN} : Value::BOOLEAN(!is_any));
  }
  const auto& elements = ListValue::GetChildren(array);
  if (elements.size() > kMaxSpelledOutElements) {
    return nullptr;
  }
  const auto with = [&](const Expression& expression, const Value& value) {
    auto result = expression.Copy();
    ReplaceElement(result, element, BoundConstantExpression{value});
    return result;
  };
  if (IsMembership(expr)) {
    auto& operands =
      predicate->Cast<BoundFunctionExpression>().GetChildrenMutable();
    auto result = std::make_unique<BoundOperatorExpression>(
      is_any ? ExpressionType::COMPARE_IN : ExpressionType::COMPARE_NOT_IN,
      LogicalType::BOOLEAN);
    auto& children = result->GetChildrenMutable();
    children.reserve(elements.size() + 1);
    children.push_back(std::move(operands[0]));
    for (const auto& value : elements) {
      children.push_back(with(*operands[1], value));
    }
    return result;
  }
  if (predicate->IsVolatile() || predicate->HasSubquery()) {
    return nullptr;
  }
  if (elements.size() == 1) {
    return with(*predicate, elements[0]);
  }
  auto result = std::make_unique<BoundConjunctionExpression>(
    is_any ? ExpressionType::CONJUNCTION_OR : ExpressionType::CONJUNCTION_AND);
  auto& children = result->GetChildrenMutable();
  children.reserve(elements.size());
  for (const auto& value : elements) {
    children.push_back(with(*predicate, value));
  }
  return result;
}

std::unique_ptr<ParsedExpression> MembershipInSubquery(
  std::unique_ptr<ParsedExpression> left,
  std::unique_ptr<ParsedExpression> array, ArrayQuantifier quantifier) {
  std::vector<std::unique_ptr<ParsedExpression>> null_element;
  null_element.push_back(ConstantExpression::Null());
  std::vector<std::unique_ptr<ParsedExpression>> elements;
  elements.push_back(std::make_unique<OperatorExpression>(
    ExpressionType::OPERATOR_COALESCE, std::move(array),
    std::make_unique<FunctionExpression>("list_value",
                                         std::move(null_element))));

  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(
    std::make_unique<FunctionExpression>("unnest", std::move(elements)));
  select->from_table = std::make_unique<EmptyTableRef>();

  auto membership = std::make_unique<SubqueryExpression>();
  membership->GetSubqueryTypeMutable() = SubqueryType::ANY;
  membership->GetComparisonTypeMutable() = ExpressionType::COMPARE_EQUAL;
  membership->GetChildMutable() = std::move(left);
  membership->SubqueryMutable() = std::make_unique<SelectStatement>();
  membership->SubqueryMutable()->node = std::move(select);
  if (quantifier == ArrayQuantifier::Any) {
    return membership;
  }
  return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT,
                                              std::move(membership));
}

std::unique_ptr<Expression> CallForElements(
  ClientContext& context, std::unique_ptr<Expression> array,
  std::unique_ptr<Expression> predicate, ColumnBinding element,
  ArrayQuantifier quantifier) {
  const bool is_any = quantifier == ArrayQuantifier::Any;
  std::vector<std::unique_ptr<Expression>> captures;
  CaptureOperands(predicate, element, captures);
  ReplaceElement(
    predicate, element,
    BoundReferenceExpression{
      Identifier{absl::StrCat(is_any ? "ANY (" : "ALL (", array->ToString(),
                              ")")},
      ListType::GetChildType(array->GetReturnType()), 0});
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(array));
  arguments.push_back(std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::LAMBDA,
    std::shared_ptr<Expression>{std::move(predicate)}, 1));
  auto call = BindBuiltinScalarFunction(
    context, is_any ? ListAnyFun::Name : ListAllFun::Name,
    std::move(arguments));
  absl::c_move(captures, std::back_inserter(call->GetChildrenMutable()));
  return call;
}

}  // namespace

void ExpressionBinder::CastUnknownArray(
  std::unique_ptr<ParsedExpression>& array, const LogicalType& compared_to) {
  const bool is_literal =
    array->GetExpressionClass() == ExpressionClass::CONSTANT &&
    array->Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING;
  const auto is_unknown_parameter = [&] {
    auto parameters = binder.GetParameters();
    if (!parameters ||
        array->GetExpressionClass() != ExpressionClass::PARAMETER) {
      return false;
    }
    const auto type = parameters->GetReturnType(
      array->Cast<ParameterExpression>().Identifier());
    return type.IsUnknown() || type.id() == LogicalTypeId::STRING_LITERAL;
  };
  if (!is_literal && !is_unknown_parameter()) {
    return;
  }
  auto element_type = LogicalType::NormalizeType(compared_to);
  if (!element_type.IsValid() || element_type.IsUnknown() ||
      element_type.id() == LogicalTypeId::SQLNULL) {
    if (!is_literal) {
      return;
    }
    element_type = LogicalType::VARCHAR;
  }
  array = std::make_unique<CastExpression>(LogicalType::LIST(element_type),
                                           std::move(array));
}

std::unique_ptr<Expression> ExpressionBinder::BindElementOperator(
  const ArrayOperatorExpression& expr, std::unique_ptr<Expression> left,
  std::unique_ptr<Expression> element) {
  ErrorData error;
  auto result = [&] -> std::unique_ptr<Expression> {
    const auto comparison = OperatorToExpressionType(expr.Operator());
    if (comparison != ExpressionType::INVALID) {
      return CreateBoundComparison(comparison, std::move(left),
                                   std::move(element), error);
    }
    std::vector<std::unique_ptr<Expression>> operands;
    operands.push_back(std::move(left));
    operands.push_back(std::move(element));
    const auto regex = FindRegexOperator(expr.Operator());
    if (regex && regex->ignores_case) {
      operands.push_back(std::make_unique<BoundConstantExpression>(Value{"i"}));
    }
    const Identifier name{regex ? RegexOperator::kFunction
                                : std::string_view{expr.Operator()}};
    auto function = GetCatalogEntry(
      AclMode::NoRights,
      EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, QualifiedName(name),
                      QueryErrorContext(expr.GetQueryLocation())),
      OnEntryNotFound::THROW_EXCEPTION);
    auto call = FunctionBinder{binder}.BindScalarFunction(
      function->Cast<ScalarFunctionCatalogEntry>(), std::move(operands), error,
      !regex, &binder);
    if (!call || !regex || !regex->negated) {
      return call;
    }
    auto negated = std::make_unique<BoundOperatorExpression>(
      ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
    negated->GetChildrenMutable().push_back(std::move(call));
    return negated;
  }();
  if (!result) {
    error.AddQueryLocation(expr);
    error.Throw();
  }
  return result;
}

BindResult ExpressionBinder::BindExpression(ArrayOperatorExpression& expr,
                                            idx_t depth) {
  const bool is_membership = IsMembership(expr);
  const bool is_subquery =
    expr.Array().GetExpressionClass() == ExpressionClass::SUBQUERY;
  auto left_copy = is_membership ? expr.Left().Copy() : nullptr;
  ErrorData error;
  auto left = BindChild(expr.LeftMutable(), depth, error);
  if (error.HasError()) {
    return BindResult(std::move(error));
  }
  const auto left_type = GetExpressionReturnType(*left);
  CastUnknownArray(expr.ArrayMutable(), left_type);
  auto array_copy = is_membership ? expr.Array().Copy() : nullptr;
  auto array = BindChild(expr.ArrayMutable(), depth, error);
  if (error.HasError()) {
    return BindResult(std::move(error));
  }
  if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES ||
      binder.GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
    return BindResult(std::make_unique<BoundConstantExpression>(
      Value(LogicalType::SQLNULL)));
  }

  if (array->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    array = BoundCastExpression::AddCastToType(
      context, std::move(array),
      LogicalType::LIST(LogicalType::NormalizeType(left_type)));
  }
  array =
    BoundCastExpression::AddArrayCastToList(context, std::move(array));
  if (array->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw ParameterNotResolvedException();
  }
  if (array->GetReturnType().id() != LogicalTypeId::LIST) {
    throw BinderException(
      expr, "op ANY/ALL (array) requires array on right side");
  }

  const auto element_type = ListType::GetChildType(array->GetReturnType());
  const ColumnBinding element{binder.GenerateTableIndex(), ProjectionIndex(0)};
  auto predicate = BindElementOperator(
    expr, std::move(left),
    std::make_unique<BoundColumnRefExpression>(element_type, element));
  if (predicate->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    predicate = BoundCastExpression::AddCastToType(
      context, std::move(predicate), LogicalType::BOOLEAN);
  }
  if (predicate->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
    throw BinderException(
      expr, "%s",
      is_subquery
        ? absl::StrCat(
            "row comparison operator must yield type boolean, not type ",
            irs::pg::TypeName(context, predicate->GetReturnType()))
        : "op ANY/ALL (array) requires operator to yield boolean");
  }

  Value elements;
  if (array->IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(context, *array, elements)) {
    if (auto result = SpellOut(predicate, element, elements, expr)) {
      return BindResult(std::move(result));
    }
  }

  LogicalType compared_type;
  if (is_membership && !lambda_bindings && !inside_try &&
      !predicate->IsVolatile() && !array->IsVolatile() &&
      IsTheSameForEveryRow(*array) && left_type.id() != LogicalTypeId::TUPLE &&
      LogicalType::TryGetMaxLogicalType(context, left_type, element_type,
                                        compared_type)) {
    auto membership = MembershipInSubquery(
      std::move(left_copy), std::move(array_copy), expr.Quantifier());
    auto result = BindExpression(membership, depth);
    if (!result.HasError()) {
      return result;
    }
  }
  return BindResult(CallForElements(context, std::move(array),
                                    std::move(predicate), element,
                                    expr.Quantifier()));
}

}  // namespace duckdb
