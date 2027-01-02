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

#include <type_traits>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin_text.hpp"
#include "server/catalog/types/oids.hpp"
#include "server/function/builtin/list.hpp"
#include "server/function/builtin/types.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/parser/expression/constant.hpp"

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

std::unique_ptr<ConstantExpression> LiteralOf(std::string_view text) {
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
    const auto alias = alias_of.empty() ? function->alias_of : alias_of;
    if (function->name != name || function->alias_of != alias) {
      auto renamed =
        std::make_shared<std::remove_cvref_t<decltype(*function)>>(*function);
      renamed->name = name;
      renamed->alias_of = alias;
      function = std::move(renamed);
    }
  }
  if (!definition->functions.Merge(std::move(functions))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("A function ", SQLQuotedIdentifier::ToString(name),
                            " with the same parameters is already registered"));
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
  definition->returns_record = macro.returns_record;
  definition->parameters.reserve(macro.parameters.size());
  for (const auto& parameter : macro.parameters) {
    auto& added = definition->parameters.emplace_back();
    added.name = parameter.name;
    if (const auto* own = FindEntry(Kind::Type, parameter.type)) {
      added.type =
        static_cast<const catalog::BuiltinTypeDefinition&>(**own).type;
    } else if (!parameter.type.empty()) {
      added.type = TypeNamed(parameter.type);
    }
    if (!parameter.default_value.empty()) {
      added.default_value = LiteralOf(parameter.default_value);
    }
  }
  const auto takes_the_same = [&](const Entry& each) {
    return each.schema == _schema && each.kind == Kind::Function &&
           absl::c_equal(
             static_cast<const catalog::BuiltinMacroDefinition&>(
               *each.definition)
               .parameters,
             definition->parameters,
             [](const auto& l, const auto& r) { return l.type == r.type; });
  };
  if (absl::c_any_of(_state->entries[macro.name], takes_the_same)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("A macro ", macro.name,
                            " with the same parameters is already registered"));
  }
  auto& added = *definition;
  Add(Kind::Function, macro.name, std::move(definition));
  return added;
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
  if (kind != Kind::Function && FindEntry(kind, name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG(magic_enum::enum_name(kind), " \"", name,
                            "\" is already registered"));
  }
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
  builtins.AddCollation("nocase", LowerFun::GetFunction(), true);
  builtins.AddCollation("noaccent", StripAccentsFun::GetFunction(), true);
  builtins.AddCollation("nfc", NFCNormalizeFun::GetFunction());
}

}  // namespace duckdb
