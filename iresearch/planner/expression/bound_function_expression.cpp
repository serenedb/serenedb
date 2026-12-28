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

#include "iresearch/planner/expression/bound_function_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "catalog/builtin.hpp"
#include "catalog/search_path.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/function/function_serialization.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static optional_ptr<const Expression> GetLambdaExpression(
  const BoundFunctionExpression& expr) {
  if (!expr.Function().HasBindLambdaCallback()) {
    return nullptr;
  }
  D_ASSERT(expr.BindInfo());
  return downCast<LambdaFunctionData>(*expr.BindInfo()).GetLambdaExpression();
}

BoundFunctionExpression::BoundFunctionExpression(
  BoundScalarFunction bound_function,
  std::vector<std::unique_ptr<Expression>> arguments,
  std::unique_ptr<FunctionData> bind_info_p, bool is_operator)
  : Expression(
      GetFunctionExpressionType(bound_function, arguments, bind_info_p.get()),
      ExpressionClass::BOUND_FUNCTION, bound_function.GetReturnType()),
    function(std::move(bound_function)),
    children(std::move(arguments)),
    bind_info(std::move(bind_info_p)),
    is_operator(is_operator) {
  D_ASSERT(!function.GetName().empty());
}

ExpressionType BoundFunctionExpression::GetFunctionExpressionType(
  const BoundScalarFunction& bound_function,
  const std::vector<std::unique_ptr<Expression>>& arguments,
  optional_ptr<FunctionData> bind_info_p) {
  FunctionToStringInput input(bound_function, bind_info_p.get(), arguments);
  return bound_function.GetExpressionType(input);
}

bool BoundFunctionExpression::IsNodeVolatile() const {
  auto lambda_expr = GetLambdaExpression(*this);
  return function.GetStability() == FunctionStability::VOLATILE ||
         (lambda_expr && lambda_expr->IsVolatile());
}

bool BoundFunctionExpression::IsConsistent() const {
  auto lambda_expr = GetLambdaExpression(*this);
  return function.GetStability() == FunctionStability::CONSISTENT &&
         (!lambda_expr || lambda_expr->IsConsistent()) &&
         Expression::IsConsistent();
}

bool BoundFunctionExpression::IsFoldable() const {
  // functions with side effects cannot be folded: they have to be executed once
  // for every row
  auto lambda_expr = GetLambdaExpression(*this);
  if (lambda_expr && lambda_expr->IsVolatile()) {
    return false;
  }
  return function.GetStability() == FunctionStability::VOLATILE
           ? false
           : Expression::IsFoldable();
}

bool BoundFunctionExpression::NodeCanThrow() const {
  auto lambda_expr = GetLambdaExpression(*this);
  return function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR ||
         (lambda_expr && lambda_expr->CanThrow());
}

bool BoundFunctionExpression::CanThrow() const {
  return function.GetErrorMode() != FunctionErrors::HIDES_ARGUMENT_ERRORS &&
         (NodeCanThrow() || Expression::CanThrow());
}

bool BoundFunctionExpression::RequiresOrderedExecution() const {
  auto lambda_expr = GetLambdaExpression(*this);
  return function.RequiresOrderedExecution() ||
         (lambda_expr && lambda_expr->RequiresOrderedExecution()) ||
         Expression::RequiresOrderedExecution();
}

bool BoundFunctionExpression::IsParallelUnsafe() const {
  auto lambda_expr = GetLambdaExpression(*this);
  return function.IsParallelUnsafe() ||
         (lambda_expr && lambda_expr->IsParallelUnsafe()) ||
         Expression::IsParallelUnsafe();
}

std::string BoundFunctionExpression::ToString() const {
  if (function.HasToStringCallback()) {
    FunctionToStringInput input(function, bind_info.get(), children);
    return function.FunctionToString(input);
  }
  auto& function_name = function.GetName().GetIdentifierName();

  std::vector<std::string> operands;
  operands.reserve(children.size());
  for (auto& child : children) {
    operands.push_back(child->ToString());
  }
  if (is_operator) {
    if (operands.size() == 1) {
      return absl::StrCat(function_name, "(", operands[0], ")");
    }
    if (auto text =
          OperatorToString(QualifiedName{function.GetName()}, operands);
        !text.empty()) {
      return text;
    }
  }
  return absl::StrCat(SQLIdentifier::ToString(function_name), "(",
                      absl::StrJoin(operands, ", "), ")");
}

bool BoundFunctionExpression::PropagatesNullValues() const {
  return function.GetNullHandling() == FunctionNullHandling::SPECIAL_HANDLING
           ? false
           : Expression::PropagatesNullValues();
}

absl::HashState BoundFunctionExpression::HashNode(absl::HashState state) const {
  return absl::HashState::combine(Expression::HashNode(std::move(state)),
                                  function);
}

bool BoundFunctionExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundFunctionExpression>(other_p);
  if (other.function != function) {
    return false;
  }
  if (!Expression::ListEquals(children, other.children)) {
    return false;
  }
  if (!FunctionData::Equals(bind_info.get(), other.bind_info.get())) {
    return false;
  }
  return scope == other.scope;
}

std::unique_ptr<Expression> BoundFunctionExpression::Copy() const {
  std::vector<std::unique_ptr<Expression>> new_children;
  new_children.reserve(children.size());
  for (auto& child : children) {
    new_children.push_back(child->Copy());
  }
  return CopyWithChildren(std::move(new_children));
}

std::unique_ptr<Expression> BoundFunctionExpression::CopyWithChildren(
  std::vector<std::unique_ptr<Expression>> new_children) const {
  std::unique_ptr<FunctionData> new_bind_info =
    bind_info ? bind_info->Copy() : nullptr;

  auto copy = std::make_unique<BoundFunctionExpression>(
    function, std::move(new_children), std::move(new_bind_info), is_operator);
  copy->scope = scope;
  copy->CopyProperties(*this);
  return std::move(copy);
}

void BoundFunctionExpression::Verify() const {
  D_ASSERT(!function.GetName().empty());
  D_ASSERT(function.GetDefinition());
}

void BoundFunctionExpression::Serialize(Serializer& serializer) const {
  Expression::Serialize(serializer);
  serializer.WriteProperty(200, "return_type", return_type);
  serializer.WriteProperty(201, "children", children);
  WriteFunction(serializer, function, bind_info.get());
  serializer.WriteProperty(202, "is_operator", is_operator);
  serializer.WritePropertyWithDefault<bool>(203, "has_scope", scope != nullptr,
                                            false);
  if (scope) {
    serializer.WriteProperty(204, "scope_role", scope->role);
    serializer.WriteProperty(205, "scope_security_definer",
                             scope->security_definer);
    serializer.WriteProperty(206, "scope_place", scope->names.place);
    serializer.WriteProperty(207, "scope_path",
                             sdb::catalog::ToString(*scope->names.path));
    serializer.WriteProperty(208, "scope_user_schema_role",
                             scope->names.user_schema_role);
    serializer.WriteProperty(209, "scope_session_objects",
                             scope->names.session_objects);
    serializer.WriteProperty(210, "scope_role_database", scope->role_database);
  }
}

std::unique_ptr<Expression> BoundFunctionExpression::Deserialize(
  Deserializer& deserializer) {
  auto return_type = deserializer.ReadProperty<LogicalType>(200, "return_type");
  auto children =
    deserializer.ReadProperty<std::vector<std::unique_ptr<Expression>>>(
      201, "children");

  auto [function, bind_data] =
    ReadScalarFunction(deserializer, children, return_type);

  auto is_operator = deserializer.ReadProperty<bool>(202, "is_operator");
  std::shared_ptr<sdb::catalog::RunScope> scope;
  if (deserializer.ReadPropertyWithExplicitDefault<bool>(203, "has_scope",
                                                         false)) {
    scope = std::make_shared<sdb::catalog::RunScope>();
    deserializer.ReadProperty(204, "scope_role", scope->role);
    deserializer.ReadProperty(205, "scope_security_definer",
                              scope->security_definer);
    deserializer.ReadProperty(206, "scope_place", scope->names.place);
    scope->names.path = std::make_shared<const sdb::catalog::SearchPath>(
      sdb::catalog::ParseSearchPath(
        deserializer.ReadProperty<std::string>(207, "scope_path")));
    deserializer.ReadProperty(208, "scope_user_schema_role",
                              scope->names.user_schema_role);
    deserializer.ReadProperty(209, "scope_session_objects",
                              scope->names.session_objects);
    deserializer.ReadProperty(210, "scope_role_database", scope->role_database);
  }

  if (function.HasBindExpressionCallback()) {
    // bind the function expression
    auto& context = deserializer.Get<ClientContext&>();
    auto bind_input =
      FunctionBindExpressionInput(context, function, bind_data, children);
    // replace the function expression with the bound expression
    auto bound_expression = function.GetBindExpressionCallback()(bind_input);
    if (bound_expression) {
      if (bound_expression->GetReturnType() != return_type) {
        return BoundCastExpression::AddCastToType(
          context, std::move(bound_expression), return_type);
      }
      return Expression::PreserveReturnType(return_type,
                                            std::move(bound_expression));
    }
    // Otherwise, fall through and continue on normally
  }
  auto result = std::make_unique<BoundFunctionExpression>(
    std::move(function), std::move(children), std::move(bind_data));
  result->is_operator = is_operator;
  result->scope = std::move(scope);
  if (result->return_type != return_type) {
    // return type mismatch - push a cast
    auto& context = deserializer.Get<ClientContext&>();
    return BoundCastExpression::AddCastToType(context, std::move(result),
                                              return_type);
  }
  return Expression::PreserveReturnType(return_type, std::move(result));
}

}  // namespace duckdb
