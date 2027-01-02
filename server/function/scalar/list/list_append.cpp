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
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

bool IsQuoted(const LogicalType& type) {
  return type.id() == LogicalTypeId::STRING_LITERAL;
}

bool IsArray(const LogicalType& type) {
  return type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY;
}

LogicalType TypeOfElement(ClientContext& context, const LogicalType& array,
                          const LogicalType& element) {
  if (!element.IsUnknown() && !IsQuoted(element)) {
    return LogicalType::NormalizeType(element);
  }
  if (!IsArray(array)) {
    return LogicalType::VARCHAR;
  }
  const auto& type = ListOrArrayChildType(array);
  LogicalType with_text;
  return IsQuoted(element) && LogicalType::TryGetMaxLogicalType(
                                context, type, LogicalType::VARCHAR, with_text)
           ? LogicalType::VARCHAR
           : type;
}

template<idx_t ELEMENT>
std::unique_ptr<FunctionData> TypeElement(BindScalarFunctionInput& input) {
  constexpr idx_t ARRAY = 1 - ELEMENT;
  for (const auto& argument : input.GetArguments()) {
    BoundParameterExpression::TakeKnownType(*argument);
  }
  const auto type_of = [&](idx_t argument) {
    return ExpressionBinder::GetExpressionReturnType(
      *input.GetArguments()[argument]);
  };
  auto array = type_of(ARRAY);
  auto element =
    TypeOfElement(input.GetClientContext(), array, type_of(ELEMENT));
  const auto joined = LogicalType::LIST(element);
  auto& function = input.GetBoundFunction();
  function.GetArguments()[ARRAY] = array.IsUnknown() || IsQuoted(array)
                                     ? joined
                                     : LogicalType::NormalizeType(array);
  function.GetArguments()[ELEMENT] = std::move(element);
  function.SetReturnType(joined);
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

template<idx_t ELEMENT>
ScalarFunction AddElement(const char* first, const char* second) {
  ScalarFunction function{
    {}, LogicalType::LIST(LogicalType::ANY), nullptr, TypeElement<ELEMENT>};
  function.GetSignature()
    .AddParameter(first, LogicalType::ANY)
    .AddParameter(second, LogicalType::ANY);
  function.SetBindExpressionCallback(JoinWithElement<ELEMENT>);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace

ScalarFunction ListAppendFun::GetFunction() { return AddElement<1>("l", "e"); }

ScalarFunction ListPrependFun::GetFunction() { return AddElement<0>("e", "l"); }

ScalarFunction ArrayAppendFun::GetFunction() {
  return AddElement<1>("arr", "el");
}

ScalarFunction ArrayPrependFun::GetFunction() {
  return AddElement<0>("el", "arr");
}

ScalarFunction ArrayPushBackFun::GetFunction() {
  return AddElement<1>("arr", "e");
}

}  // namespace duckdb
