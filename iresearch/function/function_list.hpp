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

#pragma once

#include <span>
#include <string_view>
#include <variant>

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_set.hpp"

namespace duckdb {

struct StaticFunction {
  using Make = std::variant<ScalarFunction (*)(), ScalarFunctionSet (*)(),
                            AggregateFunction (*)(), AggregateFunctionSet (*)(),
                            WindowFunction (*)(), WindowFunctionSet (*)()>;

  std::string_view name;
  std::string_view alias_of;
  std::string_view parameters;
  std::string_view description;
  std::string_view example;
  std::string_view categories;
  Make make;
};

template<typename F>
consteval StaticFunction MakeStaticFunction() {
  if constexpr (requires { typename F::ALIAS; }) {
    auto function = MakeStaticFunction<typename F::ALIAS>();
    function.alias_of = function.name;
    function.name = F::Name;
    return function;
  } else if constexpr (requires { F::GetFunctions(); }) {
    return {F::Name,        {},         F::Parameters,
            F::Description, F::Example, F::Categories,
            F::GetFunctions};
  } else {
    return {F::Name,        {},         F::Parameters,
            F::Description, F::Example, F::Categories,
            F::GetFunction};
  }
}

void RegisterFunctions(BuiltinFunctions& builtins,
                       std::span<const StaticFunction> functions);

void RegisterInternalFunctions(BuiltinFunctions& builtins);

}  // namespace duckdb
