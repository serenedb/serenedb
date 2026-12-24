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

#include "pg/catalog/functions/functions.h"

#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <utility>

namespace sdb::pg {

void RegisterScalars(duckdb::BuiltinFunctions& loader,
                     duckdb::init_local_state_t init,
                     std::span<const SystemScalar> functions) {
  for (const auto& [name, arguments, result, function, stability, fallible] :
       functions) {
    duckdb::ScalarFunction scalar{name,    arguments, result, function,
                                  nullptr, nullptr,   init};
    scalar.SetStability(stability);
    if (fallible) {
      scalar.SetFallible();
    }
    loader.AddFunction(std::move(scalar));
  }
}

void RegisterScalar(duckdb::BuiltinFunctions& loader, std::string_view name,
                    duckdb::FunctionStability stability,
                    duckdb::init_local_state_t init,
                    std::span<const duckdb::ScalarFunction> functions) {
  duckdb::ScalarFunctionSet set{std::string{name}};
  for (auto function : functions) {
    function.SetStability(stability);
    if (init) {
      function.SetInitStateCallback(init);
    }
    set.AddFunction(std::move(function));
  }
  loader.AddFunction(std::move(set));
}

std::unique_ptr<duckdb::Expression> BindNull(
  duckdb::FunctionBindExpressionInput& input) {
  return std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value{input.bound_function.GetReturnType()});
}

void RegisterFunctions(duckdb::BuiltinFunctions& loader) {
  RegisterMiscFunctions(loader);
  RegisterSessionFunctions(loader);
  RegisterDescriptionFunctions(loader);
  RegisterObjectAddressFunctions(loader);
  RegisterAclFunctions(loader);
  RegisterDbsizeFunctions(loader);
  RegisterFormatTypeFunctions(loader);
  RegisterRegprocFunctions(loader);
  RegisterRuleutilsFunctions(loader);
  RegisterSequenceFunctions(loader);
  RegisterSubscriptionFunctions(loader);
  RegisterColumnSizeFunction(loader);
  RegisterInputCheckFunctions(loader);
  RegisterWidthBucketFunctions(loader);
  RegisterInformationSchemaFunctions(loader);
}

}  // namespace sdb::pg
