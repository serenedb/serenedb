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

#include "iresearch/optimizer/matcher/function_matcher.hpp"

#include "catalog/builtin.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
namespace {

using AliasMap =
  irs::containers::FlatHashMap<std::string_view, std::vector<std::string_view>>;

const AliasMap& Aliases() {
  static const auto aliases = [] {
    AliasMap result;
    sdb::catalog::Builtins::Get().Version().ForEach(
      [&](const sdb::catalog::ObjectPtr& object) {
        if (!object ||
            object->header.kind != sdb::catalog::Kind::ScalarFunction) {
          return;
        }
        const auto& function =
          object->As<sdb::catalog::ScalarFunctionDefinition>();
        if (!function.alias_of.empty()) {
          result[function.alias_of].push_back(object->header.name);
        }
      });
    return result;
  }();
  return aliases;
}

std::vector<std::string_view> WithAliases(
  std::span<const std::string_view> names) {
  std::vector<std::string_view> result(names.begin(), names.end());
  for (const auto name : names) {
    const auto aliases = Aliases().find(name);
    if (aliases == Aliases().end()) {
      continue;
    }
    for (const auto alias : aliases->second) {
      if (!absl::c_contains(result, alias)) {
        result.push_back(alias);
      }
    }
  }
  return result;
}

}  // namespace

std::string_view PrimaryName(const BoundFunctionExpression& function) {
  const std::string_view name =
    function.Function().GetName().GetIdentifierName();
  const auto* builtin = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::ScalarFunction, name);
  if (!builtin) {
    return name;
  }
  const std::string_view alias_of =
    builtin->As<sdb::catalog::ScalarFunctionDefinition>().alias_of;
  return alias_of.empty() ? name : alias_of;
}

FunctionMatcher::FunctionMatcher(std::span<const std::string_view> names,
                                 std::span<const LogicalTypeId> arguments) {
  _overloads.emplace_back(WithAliases(names),
                          std::vector(arguments.begin(), arguments.end()));
}

FunctionMatcher&& FunctionMatcher::Or(
  std::span<const std::string_view> names,
  std::span<const LogicalTypeId> arguments) && {
  _overloads.emplace_back(WithAliases(names),
                          std::vector(arguments.begin(), arguments.end()));
  return std::move(*this);
}

std::vector<std::string_view> FunctionMatcher::Names() const {
  std::vector<std::string_view> names;
  for (const auto& overloads : _overloads) {
    names.insert(names.end(), overloads.names.begin(), overloads.names.end());
  }
  return names;
}

}  // namespace duckdb
