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

#include "server/function/types/function.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/debug/assert.hpp"
#include "server/function/builtin/loader.hpp"

namespace irs::pg {
namespace {

void ScopeToOwnTypes(duckdb::SimpleFunction& function) {
  auto& signature = function.GetSignature();
  SDB_ASSERT(absl::c_any_of(
    signature.GetParameters(),
    [](const auto& parameter) { return parameter.GetType().IsNamed(); }));
  signature.SetTypeScoped();
}

}  // namespace

void RegisterFunctions(duckdb::BuiltinFunctions& builtins,
                       Functions functions) {
  for (auto& [_, set] : functions.scalars) {
    if (builtins.FindFunction(set.name)) {
      set.ApplyToFunctions(ScopeToOwnTypes);
    }
    builtins.AddFunction(std::move(set));
  }
  for (auto& [_, set] : functions.aggregates) {
    if (builtins.FindAggregate(set.name)) {
      set.ApplyToFunctions(ScopeToOwnTypes);
    }
    builtins.AddFunction(std::move(set));
  }
}

}  // namespace irs::pg
