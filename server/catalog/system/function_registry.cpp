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

#include "server/catalog/system/function_registry.hpp"

#include <memory>
#include <utility>

#include "server/planner/expression/constant.hpp"

namespace sdb::pg {
namespace {

std::unique_ptr<duckdb::Expression> BindNull(
  duckdb::FunctionBindExpressionInput& input) {
  return std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value{input.bound_function.GetReturnType()});
}

}  // namespace

void RegisterScalars(duckdb::BuiltinFunctions& loader,
                     std::span<const SystemScalar> functions) {
  for (auto [name, function, stability, fallible] : functions) {
    function.name = name;
    function.SetStability(stability);
    if (fallible) {
      function.SetFallible();
    }
    loader.AddFunction(std::move(function));
  }
}

duckdb::ScalarFunction NullScalar(std::vector<duckdb::LogicalType> arguments,
                                  duckdb::LogicalType result) {
  duckdb::ScalarFunction function{std::move(arguments), std::move(result),
                                  nullptr};
  function.SetBindExpressionCallback(BindNull);
  return function;
}

void RegisterFunctions(duckdb::BuiltinFunctions& loader) {
  RegisterMiscFunctions(loader);
  RegisterSessionFunctions(loader);
  RegisterStatisticsFunctions(loader);
  RegisterDescriptionFunctions(loader);
  RegisterObjectAddressFunctions(loader);
  RegisterAclFunctions(loader);
  RegisterAdvisoryLockFunctions(loader);
  RegisterDbsizeFunctions(loader);
  RegisterFormatTypeFunctions(loader);
  RegisterHashFunctions(loader);
  RegisterRegprocFunctions(loader);
  RegisterRuleutilsFunctions(loader);
  RegisterSequenceFunctions(loader);
  RegisterSubscriptionFunctions(loader);
  RegisterColumnSizeFunction(loader);
  RegisterInputCheckFunctions(loader);
  RegisterWidthBucketFunctions(loader);
  RegisterInformationSchemaFunctions(loader);
  RegisterDependencyFunction(loader);
}

}  // namespace sdb::pg
