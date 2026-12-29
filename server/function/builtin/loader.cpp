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

#include "server/function/builtin/loader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <type_traits>

#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/builtin_text.hpp"
#include "server/catalog/types/oids.hpp"
#include "server/function/builtin/list.hpp"
#include "server/function/builtin/types.hpp"
#include "server/function/graph/graph_function.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/tableref/graph_table_ref.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using catalog::Kind;

constexpr auto kPgCatalog =
  static_cast<catalog::Oid>(irs::pg::kPgCatalogSchema);

Identifier BuiltinName(const Identifier& name) {
  const std::string& text = name.GetIdentifierName();
  SDB_ASSERT(!text.empty());
  return text.contains(' ') ? name : Identifier{absl::AsciiStrToLower(text)};
}

LogicalType TypeNamed(std::string_view name) {
  if (name.ends_with("[]")) {
    return LogicalType::LIST(TypeNamed(name.substr(0, name.size() - 2)));
  }
  const auto* definition = FindDefaultType(name);
  SDB_ASSERT(definition);
  return definition->type;
}

std::unique_ptr<ParsedExpression> LiteralOf(std::string_view text) {
  if (text == "NULL") {
    return ConstantExpression::Null();
  }
  if (text.starts_with('[')) {
    std::vector<std::unique_ptr<ParsedExpression>> items;
    for (const std::string_view item :
         absl::StrSplit(text.substr(1, text.size() - 2), ", ")) {
      items.push_back(LiteralOf(item));
    }
    return FunctionExpression::Builtin(Identifier{"list_value"},
                                       std::move(items));
  }
  if (text.starts_with('\'')) {
    return ConstantExpression::String(
      std::string{text.substr(1, text.size() - 2)});
  }
  if (text == "true" || text == "false") {
    return ConstantExpression::Boolean(text == "true");
  }
  return ConstantExpression::Number(text);
}

}  // namespace

BuiltinFunctions::BuiltinFunctions(catalog::Builtins& builtins)
  : _state{std::make_shared<State>(State{.builtins = builtins})},
    _schema{kPgCatalog} {}

const std::shared_ptr<catalog::Definition>* BuiltinFunctions::FindEntry(
  Kind kind, std::string_view name) const {
  const auto it = _state->entries.find(name);
  if (it == _state->entries.end()) {
    return nullptr;
  }
  const auto entry = absl::c_find_if(it->second, [&](const Entry& each) {
    return each.schema == _schema && each.kind == kind;
  });
  return entry == it->second.end() ? nullptr : &entry->definition;
}

template<typename D>
D* BuiltinFunctions::Find(std::string_view name) const {
  const auto* entry = FindEntry(D::kKind, name);
  return entry ? static_cast<D*>(entry->get()) : nullptr;
}

template<typename D, typename Set>
D& BuiltinFunctions::Merge(Set functions, std::string_view alias_of) {
  const auto name = BuiltinName(functions.name);
  auto* definition = Find<D>(name);
  if (!definition) {
    auto added = std::make_shared<D>();
    definition = added.get();
    definition->functions.name = name;
    Add(D::kKind, name, std::move(added));
  }
  for (auto& function : functions.functions) {
    definition->required |= function->required_capability;
    if (function->name != name || function->alias_of != alias_of) {
      auto renamed =
        std::make_shared<std::remove_cvref_t<decltype(*function)>>(*function);
      renamed->name = name;
      renamed->alias_of = alias_of;
      function = std::move(renamed);
    }
  }
  if (!definition->functions.Merge(std::move(functions))) {
    throw InternalException(
      "A function %s with the same parameters is already registered", name);
  }
  return *definition;
}

catalog::ScalarFunctionDefinition& BuiltinFunctions::AddFunction(
  ScalarFunction function, std::string_view alias_of) {
  return AddFunction(ScalarFunctionSet{std::move(function)}, alias_of);
}

catalog::ScalarFunctionDefinition& BuiltinFunctions::AddFunction(
  ScalarFunctionSet functions, std::string_view alias_of) {
  return Merge<catalog::ScalarFunctionDefinition>(std::move(functions),
                                                  alias_of);
}

catalog::AggregateDefinition& BuiltinFunctions::AddFunction(
  AggregateFunction function, std::string_view alias_of) {
  return AddFunction(AggregateFunctionSet{std::move(function)}, alias_of);
}

catalog::AggregateDefinition& BuiltinFunctions::AddFunction(
  AggregateFunctionSet functions, std::string_view alias_of) {
  return Merge<catalog::AggregateDefinition>(std::move(functions), alias_of);
}

catalog::WindowFunctionDefinition& BuiltinFunctions::AddFunction(
  WindowFunction function, std::string_view alias_of) {
  return AddFunction(WindowFunctionSet{std::move(function)}, alias_of);
}

catalog::WindowFunctionDefinition& BuiltinFunctions::AddFunction(
  WindowFunctionSet functions, std::string_view alias_of) {
  return Merge<catalog::WindowFunctionDefinition>(std::move(functions),
                                                  alias_of);
}

catalog::TableFunctionDefinition& BuiltinFunctions::AddFunction(
  TableFunction function) {
  return AddFunction(TableFunctionSet{std::move(function)});
}

catalog::TableFunctionDefinition& BuiltinFunctions::AddFunction(
  TableFunctionSet functions) {
  return Merge<catalog::TableFunctionDefinition>(std::move(functions));
}

catalog::PragmaFunctionDefinition& BuiltinFunctions::AddFunction(
  PragmaFunction function) {
  return AddFunction(PragmaFunctionSet{std::move(function)});
}

catalog::PragmaFunctionDefinition& BuiltinFunctions::AddFunction(
  PragmaFunctionSet functions) {
  return Merge<catalog::PragmaFunctionDefinition>(std::move(functions));
}

void BuiltinFunctions::AddFunction(CopyFunction function) {
  const auto name = BuiltinName(function.name);
  function.name = name;
  if (auto* format = Find<catalog::CopyFormatDefinition>(name)) {
    format->function = std::move(function);
    return;
  }
  Add(Kind::CopyFormat, name,
      std::make_shared<catalog::CopyFormatDefinition>(
        catalog::CopyFormatDefinition{.function = std::move(function)}));
}

catalog::BuiltinMacroDefinition& BuiltinFunctions::AddMacro(
  const BuiltinMacro& macro) {
  using Type = catalog::FunctionDefinition::Type;
  auto definition = std::make_shared<catalog::BuiltinMacroDefinition>();
  const bool is_scalar = macro.query.empty();
  definition->type = is_scalar ? Type::ScalarMacro : Type::TableMacro;
  definition->body = std::string{is_scalar ? macro.expression : macro.query};
  definition->parameters.reserve(macro.parameters.size());
  for (const auto& parameter : macro.parameters) {
    definition->parameters.push_back(ParameterOf(parameter));
  }
  definition->description.description = macro.description;
  auto& added = *definition;
  Add(Kind::Function, macro.name, std::move(definition));
  return added;
}

LogicalType BuiltinFunctions::TypeOf(std::string_view name) const {
  const auto* own = FindEntry(Kind::Type, name);
  return own ? static_cast<const catalog::BuiltinTypeDefinition&>(**own).type
             : TypeNamed(name);
}

catalog::Parameter BuiltinFunctions::ParameterOf(
  const MacroParameter& parameter) const {
  catalog::Parameter result{.name = std::string{parameter.name}};
  if (!parameter.type.empty()) {
    result.type = TypeOf(parameter.type);
  }
  if (!parameter.default_value.empty()) {
    result.default_value = LiteralOf(parameter.default_value);
  }
  return result;
}

catalog::ObjectPtr BuiltinFunctions::MacroNamed(
  std::string_view name,
  std::shared_ptr<catalog::FunctionDefinition> definition) {
  definition->type = catalog::FunctionDefinition::Type::TableMacro;
  return std::make_shared<const catalog::Object>(catalog::Object{
    .header =
      {
        .oid = _state->builtins.NewOid(),
        .parent = _schema,
        .kind = Kind::Function,
        .name = std::string{name},
      },
    .definition = std::move(definition),
  });
}

void BuiltinFunctions::AddGraphFunction(const GraphFunction& function) {
  auto signature = std::make_shared<catalog::BuiltinMacroDefinition>();
  signature->description.description = function.description;
  signature->description.categories = {"graph"};
  const auto take = [&](const MacroParameter& parameter) {
    signature->parameters.push_back(ParameterOf(parameter));
  };
  const auto take_optional = [&](std::string_view name,
                                 std::string_view type = {}) {
    take({.name = name, .type = type, .default_value = "NULL"});
  };
  take({.name = kGraphArgument});
  for (const auto& input : function.inputs) {
    if (input.kind == GraphInputKind::REQUIRED_CONDITION) {
      take({.name = input.name, .type = "boolean"});
    } else {
      take_optional(input.name, input.kind == GraphInputKind::PROPERTY
                                  ? input.type
                                  : "boolean");
    }
  }
  auto body = std::make_shared<catalog::FunctionDefinition>();
  body->body = std::string{function.query};
  for (const auto& parameter : function.parameters) {
    take(parameter);
    body->parameters.push_back(signature->parameters.back());
  }
  if (function.asks_if_weighted) {
    body->parameters.push_back(
      ParameterOf({.name = "weighted", .type = "boolean"}));
  }
  take_optional(kVertexLabelsArgument);
  take_optional(kEdgeLabelsArgument);
  if (function.weighted) {
    take_optional(kWeightArgument, "double");
  }
  if (function.GivesProperties()) {
    take_optional(kResultArgument);
  }
  for (const auto& result : function.results) {
    signature->result.push_back({
      .name = std::string{result.name},
      .type = result.IsElement() ? LogicalType::JSON() : TypeOf(result.type),
    });
  }
  auto definition = std::make_shared<catalog::GraphFunctionDefinition>();
  definition->function = &function;
  definition->signature = MacroNamed(function.name, std::move(signature));
  definition->body = MacroNamed(function.name, std::move(body));
  Add(Kind::GraphFunction, function.name, std::move(definition));
}

void BuiltinFunctions::AddView(std::string_view name, std::string_view query,
                               bool superuser_only) {
  auto view = std::make_shared<catalog::ViewDefinition>();
  view->query = catalog::ViewQuery{query};
  view->rule = _state->builtins.NewOid();
  _state->builtins.AddView(
    {
      .parent = _schema,
      .kind = Kind::View,
      .name = std::string{name},
    },
    std::move(view), superuser_only);
}

void BuiltinFunctions::AddAlias(std::string_view alias, std::string_view name) {
  const auto& source = GetFunction(name);
  auto functions = source.functions;
  functions.SetName(alias);
  auto descriptions = source.descriptions;
  AddFunction(std::move(functions), name).descriptions =
    std::move(descriptions);
}

catalog::ScalarFunctionDefinition* BuiltinFunctions::FindFunction(
  std::string_view name) const {
  return Find<catalog::ScalarFunctionDefinition>(name);
}

catalog::ScalarFunctionDefinition& BuiltinFunctions::GetFunction(
  std::string_view name) const {
  auto* function = FindFunction(name);
  SDB_ASSERT(function);
  return *function;
}

catalog::AggregateDefinition* BuiltinFunctions::FindAggregate(
  std::string_view name) const {
  return Find<catalog::AggregateDefinition>(name);
}

catalog::TableFunctionDefinition& BuiltinFunctions::GetTableFunction(
  std::string_view name) const {
  auto* function = Find<catalog::TableFunctionDefinition>(name);
  SDB_ASSERT(function);
  return *function;
}

void BuiltinFunctions::AddType(std::string_view name, LogicalType type,
                               catalog::Oid oid,
                               bind_logical_type_function_t bind) {
  auto definition = std::make_shared<catalog::BuiltinTypeDefinition>();
  definition->type = std::move(type);
  definition->constructors.name = name;
  definition->constructors.AddFunction(
    bind ? TypeConstructor::Unchecked(name, bind)
         : TypeConstructor::Identity(name));
  Add(Kind::Type, name, std::move(definition), oid);
}

void BuiltinFunctions::AddCollation(std::string_view name,
                                    ScalarFunction function, bool combinable,
                                    bool not_required_for_equality) {
  Add(
    Kind::Collation, name,
    std::make_shared<catalog::CollationDefinition>(catalog::CollationDefinition{
      .function = std::move(function),
      .combinable = combinable,
      .not_required_for_equality = not_required_for_equality,
    }));
}

void BuiltinFunctions::Add(Kind kind, std::string_view name,
                           std::shared_ptr<catalog::Definition> definition,
                           catalog::Oid oid) {
  _state->entries[name].push_back(
    {.schema = _schema, .kind = kind, .definition = definition});
  _state->builtins.Add(_schema, kind, std::string{name}, std::move(definition),
                       oid);
}

void BuiltinFunctions::Close() {
  for (const auto& [name, entries] : _state->entries) {
    for (const auto& entry : entries) {
      if (catalog::IsBuiltinFunction(entry.kind)) {
        irs::Resolve<catalog::BuiltinFunctionAxis>(entry.kind, [&]<typename D> {
          static_cast<D&>(*entry.definition).functions.Pin();
        });
      }
    }
  }
  _state->builtins.Close();
}

void RegisterDefaultFunctions(BuiltinFunctions& builtins) {
  RegisterDefaultTypes(builtins);
  RegisterInternalFunctions(builtins);
  RegisterTableFunctions(builtins);
  RegisterReadFunctions(builtins);
  RegisterArrowFunctions(builtins);
  RegisterCopyFunctions(builtins);
  RegisterPragmaFunctions(builtins);
  RegisterSystemFunctions(builtins);
  RegisterDefaultMacros(builtins);
  RegisterCentrality(builtins);
  RegisterCommunities(builtins);
  RegisterGraphPaths(builtins);
  RegisterGraphStructure(builtins);
  RegisterVertexSimilarity(builtins);
  RegisterGenerators(builtins);
  RegisterCoordinateSystems(builtins);
  builtins.AddCollation("nocase", LowerFun::GetFunction(), true);
  builtins.AddCollation("noaccent", StripAccentsFun::GetFunction(), true);
  builtins.AddCollation("nfc", NFCNormalizeFun::GetFunction());
}

}  // namespace duckdb
