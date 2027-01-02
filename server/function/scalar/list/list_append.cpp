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

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

std::unique_ptr<FunctionData> KeepKnownTypes(BindScalarFunctionInput& input) {
  const auto& arguments = input.GetArguments();
  auto& types = input.GetBoundFunction().GetArguments();
  for (idx_t i = 0; i < arguments.size(); ++i) {
    switch (ExpressionBinder::GetExpressionReturnType(*arguments[i]).id()) {
      case LogicalTypeId::UNKNOWN:
      case LogicalTypeId::SQLNULL:
      case LogicalTypeId::STRING_LITERAL:
        break;
      default:
        types[i] = arguments[i]->GetReturnType();
    }
  }
  return nullptr;
}

template<idx_t ELEMENT>
std::unique_ptr<Expression> JoinWithElement(
  FunctionBindExpressionInput& input) {
  auto& element = input.children[ELEMENT];
  std::vector<std::unique_ptr<Expression>> elements;
  elements.push_back(std::move(element));
  element =
    BindBuiltinScalarFunction(input.context, "list_value", std::move(elements));
  return BindBuiltinScalarFunction(input.context, "list_concat",
                                   std::move(input.children));
}

}  // namespace

ScalarFunction ListAppendFun::GetFunction() {
  const auto element = LogicalType::TEMPLATE("T");
  ScalarFunction function{
    {}, LogicalType::LIST(element), nullptr, KeepKnownTypes};
  function.GetSignature()
    .AddParameter("list", LogicalType::LIST(element))
    .AddParameter("element", element);
  function.SetBindExpressionCallback(JoinWithElement<1>);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

ScalarFunction ListPrependFun::GetFunction() {
  const auto element = LogicalType::TEMPLATE("T");
  ScalarFunction function{
    {}, LogicalType::LIST(element), nullptr, KeepKnownTypes};
  function.GetSignature()
    .AddParameter("element", element)
    .AddParameter("list", LogicalType::LIST(element));
  function.SetBindExpressionCallback(JoinWithElement<0>);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace duckdb
