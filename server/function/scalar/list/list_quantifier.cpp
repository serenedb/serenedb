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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/planner/expression/lambda.hpp"

namespace duckdb {
namespace {

std::unique_ptr<FunctionData> BindQuantifier(BindScalarFunctionInput& input) {
  return LambdaFunctions::ListLambdaBind(
    input.GetClientContext(), input.GetBoundFunction(), input.GetArguments());
}

std::string QuantifierToString(FunctionToStringInput& input) {
  return downCast<BoundLambdaExpression>(input.GetChild(1))
    .LambdaExpr()
    ->ToString();
}

ScalarFunction MakeQuantifier(scalar_function_t execute) {
  auto function = LambdaFunctions::ForElements(
    LogicalType::BOOLEAN, std::move(execute), BindQuantifier);
  function.SetToStringCallback(QuantifierToString);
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
