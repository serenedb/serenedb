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

#include <span>

#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

std::unique_ptr<FunctionData> BindQuantifier(BindScalarFunctionInput& input) {
  return LambdaFunctions::ListLambdaBind(
    input.GetClientContext(), input.GetBoundFunction(), input.GetArguments());
}

LogicalType BindQuantifierLambda(ClientContext&,
                                 std::span<const LogicalType> child_types,
                                 idx_t parameter_idx,
                                 optional_ptr<BindLambdaContext>) {
  return LambdaFunctions::BindBinaryChildren(child_types, parameter_idx);
}

std::string QuantifierToString(FunctionToStringInput& input) {
  return downCast<BoundLambdaExpression>(input.GetChild(1))
    .LambdaExpr()
    ->ToString();
}

ScalarFunction MakeQuantifier(scalar_function_t execute) {
  ScalarFunction function({}, LogicalType::BOOLEAN, execute, BindQuantifier,
                          nullptr, LambdaFunctions::ListLambdaInitLocalState);
  function.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
    .AddParameter("lambda", LogicalType::LAMBDA);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetSerializeCallback(ListLambdaBindData::Serialize);
  function.SetDeserializeCallback(ListLambdaBindData::Deserialize);
  function.SetBindLambdaCallback(BindQuantifierLambda);
  function.SetToStringCallback(QuantifierToString);
  function.SetFallible();
  return function;
}

}  // namespace

ScalarFunction ListAnyFun::GetFunction() {
  return MakeQuantifier(LambdaFunctions::ListAnyFunction);
}

ScalarFunction ListAllFun::GetFunction() {
  return MakeQuantifier(LambdaFunctions::ListAllFunction);
}

}  // namespace duckdb
