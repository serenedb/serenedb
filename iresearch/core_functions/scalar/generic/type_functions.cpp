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

#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

//----------------------------------------------------------------------------------------------------------------------
// typeof function
//----------------------------------------------------------------------------------------------------------------------

static void TypeOfFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  Value v(args.data[0].GetType().ToString());
  result.Reference(v, count_t(args.size()));
}

static std::unique_ptr<Expression> BindTypeOfFunctionExpression(
  FunctionBindExpressionInput& input) {
  auto& argument = *input.children[0];
  auto& return_type = argument.GetReturnType();
  if (return_type.id() == LogicalTypeId::UNKNOWN ||
      return_type.id() == LogicalTypeId::SQLNULL || argument.IsVolatile() ||
      argument.HasSubquery()) {
    // parameter - unknown return type
    return nullptr;
  }
  // emit a constant expression
  return std::make_unique<BoundConstantExpression>(
    Value(return_type.ToString()));
}

ScalarFunction TypeOfFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::VARCHAR, TypeOfFunction);
  fun.GetSignature().AddParameter("expression", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetBindExpressionCallback(BindTypeOfFunctionExpression);
  return fun;
}

//----------------------------------------------------------------------------------------------------------------------
// get_type  function
//----------------------------------------------------------------------------------------------------------------------
// This is like "typeof", except returns LogicalType::TYPE instead of VARCHAR

static void GetTypeFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  auto v = Value::TYPE(args.data[0].GetType());
  result.Reference(v, count_t(args.size()));
}

static std::unique_ptr<FunctionData> BindGetTypeFunction(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments[0]->HasParameter()) {
    throw ParameterNotResolvedException();
  }
  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
  return nullptr;
}

static std::unique_ptr<Expression> BindGetTypeFunctionExpression(
  FunctionBindExpressionInput& input) {
  auto& return_type = input.children[0]->GetReturnType();
  if (return_type.id() == LogicalTypeId::UNKNOWN ||
      return_type.id() == LogicalTypeId::SQLNULL) {
    // parameter - unknown return type
    return nullptr;
  }
  // emit a constant expression
  return std::make_unique<BoundConstantExpression>(Value::TYPE(return_type));
}

ScalarFunction GetTypeFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::TYPE(), GetTypeFunction,
                            BindGetTypeFunction);
  fun.GetSignature().AddParameter("expression", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetBindExpressionCallback(BindGetTypeFunctionExpression);
  return fun;
}

//----------------------------------------------------------------------------------------------------------------------
// make_type function
//----------------------------------------------------------------------------------------------------------------------
static void MakeTypeFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  throw InvalidInputException(
    "make_type function can only be used in constant expressions");
}

static std::unique_ptr<Expression> BindMakeTypeFunctionExpression(
  FunctionBindExpressionInput& input) {
  std::vector<std::pair<std::string, Value>> args;

  // Evaluate all arguments to constant values
  for (auto& child : input.children) {
    std::string name = child->GetAlias().GetIdentifierName();
    if (child->HasParameter()) {
      throw ParameterNotResolvedException();
    }
    if (!child->IsFoldable()) {
      throw BinderException(
        "make_type function arguments must be constant expressions");
    }
    auto val = ExpressionExecutor::EvaluateScalar(input.context, *child);
    args.emplace_back(name, val);
  }

  if (args.empty()) {
    throw BinderException("make_type function requires at least one argument");
  }

  if (args.front().second.type() != LogicalType::VARCHAR ||
      args.front().second.IsNull()) {
    throw BinderException(
      "make_type function first argument must be the type name as VARCHAR");
  }
  const auto& type_name = StringValue::Get(args.front().second);
  const auto session_binder =
    input.binder ? nullptr : Binder::CreateBinder(input.context);
  auto& binder = input.binder ? *input.binder : *session_binder;
  if (args.size() == 1) {
    return std::make_unique<BoundConstantExpression>(
      Value::TYPE(binder.GetNamedType(type_name)));
  }

  std::vector<std::unique_ptr<ParsedExpression>> type_args;
  for (idx_t i = 1; i < args.size(); i++) {
    auto& arg = args[i];
    auto result = ConstantExpression::FromValue(arg.second);
    result->SetAlias(Identifier(arg.first));

    type_args.push_back(std::move(result));
  }

  auto type = LogicalType::UNBOUND(std::make_unique<TypeExpression>(
    QualifiedName::Parse(type_name), std::move(type_args)));
  binder.BindLogicalType(type);
  return std::make_unique<BoundConstantExpression>(Value::TYPE(type));
}

ScalarFunction MakeTypeFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::TYPE(), MakeTypeFunction);
  fun.GetSignature().AddParameter("name", LogicalType::VARCHAR);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetBindExpressionCallback(BindMakeTypeFunctionExpression);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.GetSignature()
    .AddArgs("args", LogicalType::ANY)
    .AddKwargs("kwargs", LogicalType::ANY);
  return fun;
}

}  // namespace duckdb
