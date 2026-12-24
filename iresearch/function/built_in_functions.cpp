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

#include "iresearch/function/built_in_functions.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <type_traits>
#include <variant>

#include "catalog/tree.h"
#include "iresearch/function/default_types.hpp"
#include "iresearch/function/function_list.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/pg/catalog/oids.hpp"
#include "iresearch/utils/assert.hpp"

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

constexpr bool IsInSchema(Kind kind) noexcept {
  switch (kind) {
    case Kind::SecretType:
    case Kind::SecretProvider:
    case Kind::Wrapper:
    case Kind::Language:
    case Kind::AccessMethod:
      return false;
    default:
      return true;
  }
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
D& BuiltinFunctions::Merge(Set functions) {
  const auto name = BuiltinName(functions.name);
  auto* definition = Find<D>(name);
  if (!definition) {
    auto added = std::make_shared<D>();
    definition = added.get();
    definition->functions.name = name;
    Add(D::kKind, name, std::move(added));
  }
  for (auto& function : functions.functions) {
    function->GetSignature().Verify();
    definition->required |= function->required_capability;
    if (function->name != name) {
      auto renamed =
        std::make_shared<std::remove_cvref_t<decltype(*function)>>(*function);
      renamed->name = name;
      function = std::move(renamed);
    }
  }
  definition->functions.Merge(std::move(functions));
  return *definition;
}

catalog::ScalarFunctionDefinition& BuiltinFunctions::AddFunction(
  ScalarFunction function) {
  return AddFunction(ScalarFunctionSet{std::move(function)});
}

catalog::ScalarFunctionDefinition& BuiltinFunctions::AddFunction(
  ScalarFunctionSet functions) {
  return Merge<catalog::ScalarFunctionDefinition>(std::move(functions));
}

catalog::AggregateDefinition& BuiltinFunctions::AddFunction(
  AggregateFunction function) {
  return AddFunction(AggregateFunctionSet{std::move(function)});
}

catalog::AggregateDefinition& BuiltinFunctions::AddFunction(
  AggregateFunctionSet functions) {
  return Merge<catalog::AggregateDefinition>(std::move(functions));
}

catalog::WindowFunctionDefinition& BuiltinFunctions::AddFunction(
  WindowFunction function) {
  return AddFunction(WindowFunctionSet{std::move(function)});
}

catalog::WindowFunctionDefinition& BuiltinFunctions::AddFunction(
  WindowFunctionSet functions) {
  return Merge<catalog::WindowFunctionDefinition>(std::move(functions));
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

std::vector<catalog::BuiltinMacroDefinition*> BuiltinFunctions::AddMacro(
  std::string_view name, std::string_view definition) {
  auto parser = Parser::GetBuiltinParser();
  parser.ParseQuery(absl::StrCat("CREATE MACRO macro", definition));
  SDB_ASSERT(parser.statements.size() == 1);
  auto& info = parser.statements.front()
                 ->Cast<CreateStatement>()
                 .info->Cast<CreateFunctionInfo>();
  std::vector<catalog::BuiltinMacroDefinition*> added;
  added.reserve(info.overloads.size());
  for (auto& overload : info.overloads) {
    auto macro = std::make_shared<catalog::BuiltinMacroDefinition>();
    macro->type = info.type;
    macro->body = std::move(overload.body);
    macro->parameters.reserve(overload.parameters.size());
    for (auto& parameter : overload.parameters) {
      if (parameter.type && parameter.type->IsUnbound()) {
        parameter.type = UnboundType::TryDefaultBind(*parameter.type);
      }
      macro->parameters.push_back({
        .name = parameter.name.GetIdentifierName(),
        .type = std::move(parameter.type),
        .default_value = std::move(parameter.default_value),
        .mode = parameter.mode,
      });
    }
    added.push_back(macro.get());
    _state->macros.push_back(macro);
    Add(Kind::Function, name, std::move(macro));
  }
  return added;
}

void BuiltinFunctions::AddView(std::string_view name, std::string_view query) {
  auto view = std::make_shared<catalog::ViewDefinition>();
  view->query = Parser::GetBuiltinParser().ParseSelectNode(query);
  view->has_star = true;
  view->security_invoker = true;
  _state->views.push_back(view);
  Add(Kind::View, name, std::move(view));
}

void BuiltinFunctions::AddAlias(std::string_view alias, std::string_view name) {
  const auto& source = GetFunction(name);
  auto functions = source.functions;
  functions.SetName(alias);
  auto descriptions = source.descriptions;
  auto& added = AddFunction(std::move(functions));
  added.descriptions = std::move(descriptions);
  added.alias_of = name;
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
  const auto schema = IsInSchema(kind) ? _schema : catalog::Oid{0};
  _state->entries[name].push_back(
    {.schema = schema, .kind = kind, .definition = definition});
  _state->builtins.Add(schema, kind, std::string{name}, std::move(definition),
                       oid);
}

Kind BuiltinFunctions::KindOfCall(std::string_view name,
                                  catalog::FunctionDefinition::Type macro,
                                  std::initializer_list<Kind> kinds) const {
  const auto it =
    absl::c_find_if(kinds, [&](Kind kind) { return FindEntry(kind, name); });
  if (it != kinds.end()) {
    return *it;
  }
  const auto* function = Find<catalog::FunctionDefinition>(name);
  return function && function->type == macro ? Kind::Function : Kind::None;
}

template<typename Tree>
void BuiltinFunctions::MarkBuiltins(std::shared_ptr<const Tree>& tree) const {
  using Type = catalog::FunctionDefinition::Type;
  if (!tree) {
    return;
  }
  auto marked = tree->Copy();
  catalog::VisitTree(
    *marked,
    catalog::TreeVisitor{
      .expression =
        [&](ParsedExpression& node) {
          switch (node.GetExpressionClass()) {
            case ExpressionClass::FUNCTION: {
              auto& call = node.Cast<FunctionExpression>();
              call.reference.builtin = KindOfCall(
                call.FunctionName(), Type::ScalarMacro,
                {Kind::ScalarFunction, Kind::Aggregate, Kind::WindowFunction});
              break;
            }
            case ExpressionClass::WINDOW: {
              auto& call = node.Cast<WindowExpression>();
              call.reference.builtin =
                KindOfCall(call.FunctionName(), Type::ScalarMacro,
                           {Kind::WindowFunction, Kind::Aggregate});
              break;
            }
            case ExpressionClass::TYPE: {
              auto& type = node.Cast<TypeExpression>();
              if (FindEntry(Kind::Type, type.GetTypeName())) {
                type.reference.builtin = Kind::Type;
              }
              break;
            }
            default:
              break;
          }
        },
      .relation =
        [&](std::unique_ptr<TableRef>& node) {
          if (node->type == TableReferenceType::TABLE_FUNCTION) {
            auto& call = node->Cast<TableFunctionRef>()
                           .function->Cast<FunctionExpression>();
            call.reference.builtin = KindOfCall(
              call.FunctionName(), Type::TableMacro, {Kind::TableFunction});
          }
        },
      .query = [](QueryNode&) {},
    });
  tree = std::move(marked);
}

void BuiltinFunctions::Close() {
  SDB_ASSERT(_schema == kPgCatalog);
  for (const auto& macro : _state->macros) {
    for (auto& parameter : macro->parameters) {
      MarkBuiltins(parameter.default_value);
    }
    if (auto* expression =
          std::get_if<catalog::StoredExpression>(&macro->body)) {
      MarkBuiltins(*expression);
    } else {
      for (auto& query :
           std::get<std::vector<catalog::StoredQuery>>(macro->body)) {
        MarkBuiltins(query);
      }
    }
  }
  for (const auto& view : _state->views) {
    MarkBuiltins(view->query);
  }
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
  RegisterCoordinateSystems(builtins);
  builtins.AddCollation("nocase", LowerFun::GetFunction(), true);
  builtins.AddCollation("noaccent", StripAccentsFun::GetFunction(), true);
  builtins.AddCollation("nfc", NFCNormalizeFun::GetFunction());
}

}  // namespace duckdb
