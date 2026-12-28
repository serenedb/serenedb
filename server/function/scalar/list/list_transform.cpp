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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/lambda.hpp"

namespace duckdb {

static std::unique_ptr<FunctionData> ListTransformBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  // the list column and the bound lambda expression
  D_ASSERT(arguments.size() == 2);
  LambdaFunctions::RequireLambda(*arguments[1]);

  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));

  auto& bound_lambda_expr = downCast<BoundLambdaExpression>(*arguments[1]);
  bound_function.SetReturnType(
    LogicalType::LIST(bound_lambda_expr.LambdaExpr()->GetReturnType()));
  auto has_index = bound_lambda_expr.ParameterCount() == 2;
  return LambdaFunctions::ListLambdaBind(context, bound_function, arguments,
                                         has_index);
}

static LogicalType ListTransformBindLambda(
  ClientContext& context, std::span<const LogicalType> function_child_types,
  const idx_t parameter_idx,
  optional_ptr<BindLambdaContext> bind_lambda_context) {
  return LambdaFunctions::BindBinaryChildren(function_child_types,
                                             parameter_idx);
}

ScalarFunction ListTransformFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::LIST(LogicalType::ANY),
                     LambdaFunctions::ListTransformFunction, ListTransformBind,
                     nullptr, LambdaFunctions::ListLambdaInitLocalState);
  fun.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
    .AddParameter("lambda", LogicalType::LAMBDA);

  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetSerializeCallback(ListLambdaBindData::Serialize);
  fun.SetDeserializeCallback(ListLambdaBindData::Deserialize);
  fun.SetBindLambdaCallback(ListTransformBindLambda);
  // the lambda expression that is executed for every element can throw
  fun.SetFallible();

  return fun;
}

}  // namespace duckdb
