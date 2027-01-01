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

#include "server/function/builtin/lookup.hpp"

#include <absl/algorithm/container.h>

#include <span>
#include <utility>

#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/binder.hpp"
#include "server/function/overloads.hpp"

namespace duckdb {
namespace {

template<typename D>
const auto& Overloads(std::string_view name) {
  return sdb::catalog::Builtins::Get().Get<D>(name).functions;
}

template<typename D, typename Function>
const sdb::catalog::Object* ObjectWithOverload(const Function& function) {
  const auto& overload = function.GetDefinition();
  const auto& builtins = sdb::catalog::Builtins::Get().Version();
  const sdb::catalog::Object* found = nullptr;
  builtins.ForEachIn(
    0, sdb::catalog::NameSet::Schemas,
    [&](std::string_view, const sdb::catalog::ObjectPtr& schema) {
      builtins.ForEachFunction(
        schema->header.oid, overload->GetName(),
        [&](const sdb::catalog::ObjectPtr& object) {
          const auto* definition = object->If<D>();
          if (definition && absl::c_linear_search(
                              definition->functions.functions, overload)) {
            found = object.get();
          }
        });
    });
  return found;
}

}  // namespace

const sdb::catalog::Object* BuiltinOf(const BoundScalarFunction& function) {
  return ObjectWithOverload<sdb::catalog::ScalarFunctionDefinition>(function);
}

const sdb::catalog::Object* BuiltinOf(const BoundTableFunction& function) {
  return ObjectWithOverload<sdb::catalog::TableFunctionDefinition>(function);
}

std::shared_ptr<const ScalarFunction> GetBuiltinScalarFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments) {
  return Overloads<sdb::catalog::ScalarFunctionDefinition>(name)
    .GetFunctionByArguments(context, arguments);
}

std::shared_ptr<const AggregateFunction> GetBuiltinAggregateFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments) {
  return Overloads<sdb::catalog::AggregateDefinition>(name)
    .GetFunctionByArguments(context, arguments);
}

std::shared_ptr<const AggregateFunction> TryGetBuiltinAggregateFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments) {
  const auto& functions = Overloads<sdb::catalog::AggregateDefinition>(name);
  const auto cheapest = ChooseOverloads(functions, ArgumentTypesOf(arguments));
  return cheapest.size() == 1 ? functions.functions[cheapest.front()] : nullptr;
}

std::shared_ptr<const WindowFunction> GetBuiltinWindowFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments) {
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
  SDB_ENSURE(bound->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION,
             "binding ", name, " gave no call");
  return downCast<BoundFunctionExpression>(std::move(bound));
}

std::unique_ptr<BoundAggregateExpression> BindBuiltinAggregate(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<Expression> filter, AggregateType type) {
  const auto& functions = Overloads<sdb::catalog::AggregateDefinition>(name);
  ArgumentTypes types;
  types.reserve(children.size());
  for (const auto& child : children) {
    types.push_back({.name = {}, .type = &child->GetReturnType()});
  }
  std::unique_ptr<irs::pg::SqlErrorData> error;
  const auto chosen =
    ChooseOverload(context, functions.name, functions, types, error);
  if (!chosen.IsValid()) {
    irs::ThrowSqlError(std::move(*error));
  }
  return FunctionBinder{context}.BindAggregateFunction(
    functions.GetFunctionByOffset(chosen.GetIndex()), std::move(children),
    std::move(filter), type);
}

}  // namespace duckdb
