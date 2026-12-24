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

#include <absl/algorithm/container.h>

#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/oid.h"
#include "iresearch/common/types.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/type_constructor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class BuiltinFunctions final {
 public:
  explicit BuiltinFunctions(sdb::catalog::Builtins& builtins);

  BuiltinFunctions InSchema(sdb::catalog::Oid schema) const {
    auto other = *this;
    other._schema = schema;
    return other;
  }

  CastFunctionSet& Casts() const noexcept { return _state->builtins.Casts(); }

  sdb::catalog::ScalarFunctionDefinition& AddFunction(ScalarFunction function);
  sdb::catalog::ScalarFunctionDefinition& AddFunction(
    ScalarFunctionSet functions);
  sdb::catalog::AggregateDefinition& AddFunction(AggregateFunction function);
  sdb::catalog::AggregateDefinition& AddFunction(
    AggregateFunctionSet functions);
  sdb::catalog::WindowFunctionDefinition& AddFunction(WindowFunction function);
  sdb::catalog::WindowFunctionDefinition& AddFunction(
    WindowFunctionSet functions);
  sdb::catalog::TableFunctionDefinition& AddFunction(TableFunction function);
  sdb::catalog::TableFunctionDefinition& AddFunction(
    TableFunctionSet functions);
  sdb::catalog::PragmaFunctionDefinition& AddFunction(PragmaFunction function);
  sdb::catalog::PragmaFunctionDefinition& AddFunction(
    PragmaFunctionSet functions);
  void AddFunction(CopyFunction function);

  std::vector<sdb::catalog::BuiltinMacroDefinition*> AddMacro(
    std::string_view name, std::string_view definition);
  void AddView(std::string_view name, std::string_view query);
  void AddView(sdb::catalog::Header header,
               std::shared_ptr<sdb::catalog::ViewDefinition> view) {
    _state->views.push_back(view);
    _state->builtins.Add(std::move(header), std::move(view));
  }
  void AddAlias(std::string_view alias, std::string_view name);

  bool HasFunction(std::string_view name) const {
    const auto it = _state->entries.find(name);
    return it != _state->entries.end() &&
           absl::c_any_of(it->second, [](const Entry& entry) {
             return entry.kind == sdb::catalog::Kind::Function ||
                    sdb::catalog::IsBuiltinFunction(entry.kind);
           });
  }
  sdb::catalog::ScalarFunctionDefinition* FindFunction(
    std::string_view name) const;
  sdb::catalog::ScalarFunctionDefinition& GetFunction(
    std::string_view name) const;
  sdb::catalog::AggregateDefinition* FindAggregate(std::string_view name) const;
  sdb::catalog::TableFunctionDefinition& GetTableFunction(
    std::string_view name) const;

  void AddType(std::string_view name, LogicalType type, sdb::catalog::Oid oid,
               bind_logical_type_function_t bind = nullptr);
  void AddCollation(std::string_view name, ScalarFunction function,
                    bool combinable = false,
                    bool not_required_for_equality = false);
  void AddCastFunction(const LogicalType& source, const LogicalType& target,
                       bind_cast_function_t function,
                       int64_t implicit_cast_cost = -1) {
    Casts().RegisterCastFunction(source, target, function, implicit_cast_cost);
  }
  void AddCastFunction(const LogicalType& source, const LogicalType& target,
                       BoundCastInfo function,
                       int64_t implicit_cast_cost = -1) {
    Casts().RegisterCastFunction(source, target, std::move(function),
                                 implicit_cast_cost);
  }
  void AddCombineTypesRule(CombineTypesRule rule) {
    Casts().RegisterCombineTypesRule(rule);
  }
  void Add(sdb::catalog::Kind kind, std::string_view name,
           std::shared_ptr<sdb::catalog::Definition> definition,
           sdb::catalog::Oid oid = 0);

  void Close();

 private:
  struct Entry {
    sdb::catalog::Oid schema = 0;
    sdb::catalog::Kind kind = sdb::catalog::Kind::None;
    std::shared_ptr<sdb::catalog::Definition> definition;
  };

  struct State {
    sdb::catalog::Builtins& builtins;
    irs::containers::FlatHashMap<std::string, std::vector<Entry>> entries;
    std::vector<std::shared_ptr<sdb::catalog::BuiltinMacroDefinition>> macros;
    std::vector<std::shared_ptr<sdb::catalog::ViewDefinition>> views;
  };

  const std::shared_ptr<sdb::catalog::Definition>* FindEntry(
    sdb::catalog::Kind kind, std::string_view name) const;
  template<typename D>
  D* Find(std::string_view name) const;
  template<typename D, typename Set>
  D& Merge(Set functions);

  sdb::catalog::Kind KindOfCall(
    std::string_view name, sdb::catalog::FunctionDefinition::Type macro,
    std::initializer_list<sdb::catalog::Kind> kinds) const;
  template<typename Tree>
  void MarkBuiltins(std::shared_ptr<const Tree>& tree) const;

  std::shared_ptr<State> _state;
  sdb::catalog::Oid _schema;
};

void RegisterDefaultFunctions(BuiltinFunctions& builtins);

void RegisterArrowFunctions(BuiltinFunctions& builtins);
void RegisterCoordinateSystems(BuiltinFunctions& builtins);
void RegisterCopyFunctions(BuiltinFunctions& builtins);
void RegisterDefaultMacros(BuiltinFunctions& builtins);
void RegisterPragmaFunctions(BuiltinFunctions& builtins);
void RegisterReadFunctions(BuiltinFunctions& builtins);
void RegisterSystemFunctions(BuiltinFunctions& builtins);
void RegisterTableFunctions(BuiltinFunctions& builtins);

}  // namespace duckdb
