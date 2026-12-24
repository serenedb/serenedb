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

#include "iresearch/function/builtin_function_lookup.hpp"

#include <utility>

#include "catalog/builtin.h"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

template<typename D>
const auto& Overloads(std::string_view name) {
  return sdb::catalog::Builtins::Get().Get<D>(name).functions;
}

}  // namespace

std::shared_ptr<const ScalarFunction> GetBuiltinScalarFunction(
  ClientContext& context, std::string_view name,
  const std::vector<LogicalType>& arguments) {
  return Overloads<sdb::catalog::ScalarFunctionDefinition>(name)
    .GetFunctionByArguments(context, arguments);
}

std::shared_ptr<const AggregateFunction> GetBuiltinAggregateFunction(
  ClientContext& context, std::string_view name,
  const std::vector<LogicalType>& arguments) {
  return Overloads<sdb::catalog::AggregateDefinition>(name)
    .GetFunctionByArguments(context, arguments);
}

std::shared_ptr<const AggregateFunction> TryGetBuiltinAggregateFunction(
  ClientContext& context, std::string_view name,
  const std::vector<LogicalType>& arguments) {
  const auto& functions = Overloads<sdb::catalog::AggregateDefinition>(name);
  ErrorData error;
  FunctionBinder binder{context};
  const auto offset =
    binder.BindFunction(functions.name, functions, arguments, error);
  return offset.IsValid() ? functions.GetFunctionByOffset(offset.GetIndex())
                          : nullptr;
}

std::shared_ptr<const WindowFunction> GetBuiltinWindowFunction(
  ClientContext& context, std::string_view name,
  const std::vector<LogicalType>& arguments) {
  return Overloads<sdb::catalog::WindowFunctionDefinition>(name)
    .GetFunctionByArguments(context, arguments);
}

std::unique_ptr<Expression> BindBuiltinScalarExpression(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children) {
  return FunctionBinder{context}.BindScalarFunction(name, std::move(children));
}

std::unique_ptr<BoundFunctionExpression> BindBuiltinScalarFunction(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children) {
  auto bound = BindBuiltinScalarExpression(context, name, std::move(children));
  if (bound->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    throw InternalException("%s was not bound as a function call", name);
  }
  return irs::utils::downCast<BoundFunctionExpression>(std::move(bound));
}

std::unique_ptr<BoundAggregateExpression> BindBuiltinAggregate(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<Expression> filter, AggregateType type) {
  std::vector<LogicalType> arguments;
  arguments.reserve(children.size());
  for (const auto& child : children) {
    arguments.push_back(child->GetReturnType());
  }
  return FunctionBinder{context}.BindAggregateFunction(
    GetBuiltinAggregateFunction(context, name, arguments), std::move(children),
    std::move(filter), type);
}

}  // namespace duckdb
