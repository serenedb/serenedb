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

#include "server/function/type_constructor.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstdint>
#include <numeric>
#include <span>
#include <string_view>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/names.hpp"
#include "server/function/overloads.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/remote/source.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

LogicalType BindIdentity(BindLogicalTypeInput& input) {
  return input.base_type;
}

std::string ToString(const FunctionParameter& parameter) {
  const auto type = parameter.GetType().ToString();
  switch (parameter.GetKind()) {
    case FunctionParameterKind::VAR_POSITIONAL:
      return absl::StrCat(type, "...");
    case FunctionParameterKind::VAR_KEYWORD:
      return absl::StrCat(parameter.GetName(), " := ", type, "...");
    default: {
      const auto* value = parameter.GetDefaultValue();
      return absl::StrCat(parameter.GetName(), " ", type, value ? " := " : "",
                          value ? value->ToString() : std::string{});
    }
  }
}

std::string CandidatesOf(const TypeConstructorSet& constructors,
                         std::span<const uint32_t> indexes) {
  std::string text{"\n\tCandidate definitions:"};
  for (const auto index : indexes) {
    const auto& signature = constructors.functions[index]->GetSignature();
    absl::StrAppend(
      &text, "\n\t", constructors.name, "(",
      absl::StrJoin(signature.GetParameters(), ", ",
                    [](std::string* out, const FunctionParameter& parameter) {
                      absl::StrAppend(out, ToString(parameter));
                    }),
      ")");
  }
  return text;
}

std::string ArgumentsOf(const std::vector<TypeArgument>& arguments) {
  return absl::StrCat(
    "(",
    absl::StrJoin(arguments, ", ",
                  [](std::string* out, const TypeArgument& argument) {
                    absl::StrAppend(out, argument.GetName(),
                                    argument.HasName() ? " := " : "",
                                    argument.GetType().ToString());
                  }),
    ")");
}

Value ToValue(const TypeArgument& argument) {
  return argument.IsTypeArgument() ? Value::TYPE(argument.GetTypeArgument())
                                   : argument.GetValue();
}

TypeArgument ConvertTo(const LogicalType& type, const TypeArgument& argument,
                       const std::string& name, idx_t position,
                       std::string_view type_name) {
  const auto location = argument.GetQueryLocation();
  if (argument.IsTypeArgument() && type.id() == LogicalTypeId::TYPE) {
    return {name, argument.GetTypeArgument(), location};
  }
  auto value = ToValue(argument);
  if (type.id() == LogicalTypeId::ANY ||
      (!value.IsNull() && value.type() == type)) {
    return {name, std::move(value), location};
  }
  const auto parameter = [&] {
    return name.empty() ? absl::StrCat(position + 1)
                        : SQLQuotedIdentifier::ToString(name);
  };
  if (value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("Type parameter ", parameter(), " for type ",
              SQLQuotedIdentifier::ToString(type_name), " cannot be NULL"),
      CURSOR_POS(location.CursorPosition()));
  }
  std::string error;
  auto converted = value.DefaultTryCastAs(type, &error);
  if (!converted) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Type parameter ", parameter(), " for type ",
              SQLQuotedIdentifier::ToString(type_name), " must be of type ",
              type.ToString(), ", but ", value.ToString(),
              " could not be converted: ", error),
      CURSOR_POS(location.CursorPosition()));
  }
  return {name, *std::move(converted), location};
}

std::vector<TypeArgument> Arrange(const FunctionSignature& signature,
                                  const std::vector<TypeArgument>& arguments,
                                  std::string_view type_name,
                                  QueryLocation location) {
  const auto places = signature.GetPositionalParameterCount();
  const auto positional = static_cast<uint32_t>(
    absl::c_find_if(arguments,
                    [](const auto& argument) { return argument.HasName(); }) -
    arguments.begin());
  std::vector<const TypeArgument*> placed(places);
  std::vector<uint32_t> rest;
  for (uint32_t i = 0; i < positional; ++i) {
    if (i < places) {
      placed[i] = &arguments[i];
    } else {
      rest.push_back(i);
    }
  }
  NamedPlaces named{signature, positional, arguments.size() - positional};
  for (auto i = positional; i < arguments.size(); ++i) {
    const auto& argument = arguments[i];
    const auto& name = argument.GetName();
    const auto place = named.Take(name);
    switch (place.conflict) {
      case NameConflict::None:
        break;
      case NameConflict::GivenTwice:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Duplicate type parameter ", name, " for type ",
                  SQLQuotedIdentifier::ToString(type_name)),
          CURSOR_POS(argument.GetQueryLocation().CursorPosition()));
      case NameConflict::GivenByPosition:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Type parameter ", SQLQuotedIdentifier::ToString(name),
                  " for type ", SQLQuotedIdentifier::ToString(type_name),
                  " was provided both by position and by name"),
          CURSOR_POS(argument.GetQueryLocation().CursorPosition()));
    }
    if (place.parameter.IsValid()) {
      placed[place.parameter.GetIndex()] = &argument;
    } else {
      rest.push_back(i);
    }
  }

  std::vector<TypeArgument> result;
  result.reserve(places + rest.size());
  for (idx_t i = 0; i < places; ++i) {
    const auto& parameter = signature.GetParameter(i);
    const auto& name = parameter.GetName().GetIdentifierName();
    if (placed[i]) {
      result.push_back(
        ConvertTo(parameter.GetType(), *placed[i], name, i, type_name));
      continue;
    }
    const auto* value = parameter.GetDefaultValue();
    SDB_ENSURE(value, "missing parameter ", name, " for type ", type_name);
    result.push_back(ConvertTo(parameter.GetType(), {name, *value, location},
                               name, i, type_name));
  }
  for (const auto i : rest) {
    const auto& argument = arguments[i];
    const auto* parameter =
      argument.HasName() ? signature.GetKwargs() : signature.GetArgs();
    result.push_back(ConvertTo(parameter->GetType(), argument,
                               argument.GetName(), i, type_name));
  }
  return result;
}

bool HasCollation(const std::vector<TypeArgument>& arguments) {
  return !arguments.empty() && !arguments.back().IsTypeArgument() &&
         arguments.back().GetName() == "collation";
}

std::vector<TypeArgument> WithoutCollation(
  const std::vector<TypeArgument>& arguments) {
  return {arguments.begin(), arguments.end() - 1};
}

LogicalType Collated(optional_ptr<ClientContext> context,
                     const LogicalType& type, const TypeArgument& written) {
  if (type.id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("Only VARCHAR columns can have collations!"),
                    CURSOR_POS(written.GetQueryLocation().CursorPosition()));
  }
  const auto collation = ConvertTo(LogicalType::VARCHAR, written,
                                   written.GetName(), 0, type.ToString());
  const auto& name = StringValue::Get(collation.GetValue());
  if (context) {
    ExpressionBinder::TestCollation(*context, name);
  }
  return LogicalType::VARCHAR_COLLATION(type, name);
}

LogicalType BindCollation(BindLogicalTypeInput& input) {
  return Collated(input.context, input.base_type, input.modifiers[0]);
}

LogicalType RowType(const std::string& name, const auto& definition) {
  child_list_t<LogicalType> fields;
  fields.reserve(definition.columns.size());
  for (const auto& column : definition.columns) {
    fields.emplace_back(column.name, column.type);
  }
  return LogicalType::STRUCT(std::move(fields))
    .WithOid(definition.row_type, name, definition.array_type);
}

LogicalType StoredType(const catalog::Object& object,
                       const catalog::TypeDefinition& definition) {
  const auto& header = object.header;
  if (catalog::IsBuiltin(header.oid)) {
    return definition.type;
  }
  return catalog::HasBaseType(object)
           ? definition.type.Derive(header.oid, header.name,
                                    definition.array_type,
                                    static_cast<bool>(definition.domain))
           : definition.type.WithOid(header.oid, header.name,
                                     definition.array_type);
}

}  // namespace

TypeConstructor::TypeConstructor(Identifier name, FunctionSignature signature,
                                 bind_logical_type_function_t bind)
  : SimpleFunction{std::move(name), std::move(signature)}, _bind{bind} {
  GetSignature().Verify();
}

FunctionSignature TypeConstructor::Signature() {
  return {std::vector<FunctionParameter>{}, LogicalType::TYPE()};
}

TypeConstructor TypeConstructor::Identity(Identifier name) {
  return {std::move(name), Signature(), BindIdentity};
}

TypeConstructor TypeConstructor::Collation(Identifier name) {
  return {std::move(name),
          Signature().AddParameter("collation", LogicalType::VARCHAR),
          BindCollation};
}

TypeConstructor TypeConstructor::Unchecked(Identifier name,
                                           bind_logical_type_function_t bind) {
  return {std::move(name),
          Signature()
            .AddArgs("args", LogicalType::ANY)
            .AddKwargs("kwargs", LogicalType::ANY),
          bind};
}

LogicalType TypeConstructorSet::Bind(optional_ptr<ClientContext> context,
                                     const LogicalType& base_type,
                                     const std::vector<TypeArgument>& arguments,
                                     QueryLocation location) const {
  if (HasCollation(arguments)) {
    return Collated(
      context, Bind(context, base_type, WithoutCollation(arguments), location),
      arguments.back());
  }
  const auto& first = *functions.front();
  if (first.GetSignature().GetParameterCount() == 0) {
    if (arguments.empty()) {
      return first.Bind({context, base_type, arguments, location});
    }
    if (functions.size() == 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Type ", SQLQuotedIdentifier::ToString(name),
                              " does not take any type parameters"),
                      CURSOR_POS(location.CursorPosition()));
    }
  }

  ArgumentTypes types;
  types.reserve(arguments.size());
  for (const auto& argument : arguments) {
    if (!argument.HasName() && !types.empty() && !types.back().name.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Type parameter ", ToValue(argument).ToString(),
                              " for type ", SQLQuotedIdentifier::ToString(name),
                              " cannot follow a named type parameter"),
                      CURSOR_POS(argument.GetQueryLocation().CursorPosition()));
    }
    types.push_back(
      argument.IsTypeArgument()
        ? ArgumentType{.name = argument.GetName(), .type = &argument.GetType()}
        : ArgumentTypeOf(argument.GetName(), argument.GetType(),
                         argument.GetValue()));
  }
  const auto cheapest = ChooseOverloads(*this, types);
  if (cheapest.empty()) {
    const auto all = irs::Indexes<uint32_t>(functions.size());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Type ", SQLQuotedIdentifier::ToString(name),
              arguments.empty() ? " requires type parameters"
                                : " does not accept type parameters ",
              arguments.empty() ? std::string{} : ArgumentsOf(arguments),
              CandidatesOf(*this, all)),
      CURSOR_POS(location.CursorPosition()));
  }
  if (cheapest.size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_AMBIGUOUS_FUNCTION),
      ERR_MSG("Could not choose a definition of type ",
              SQLQuotedIdentifier::ToString(name), " for the type parameters ",
              ArgumentsOf(arguments),
              ". In order to select one, please add explicit type casts.",
              CandidatesOf(*this, cheapest)),
      CURSOR_POS(location.CursorPosition()));
  }
  const auto& constructor = *functions[cheapest.front()];
  const auto modifiers =
    Arrange(constructor.GetSignature(), arguments, name, location);
  return constructor.Bind({context, base_type, modifiers, location});
}

LogicalType TypeOf(const catalog::Object& object, catalog::Oid oid) {
  const auto of_definition = [&](const auto& definition, LogicalType type) {
    return oid != 0 && oid == definition.array_type
             ? LogicalType::LIST(std::move(type))
             : type;
  };
  if (const auto* table = object.If<catalog::TableDefinition>()) {
    return of_definition(*table, RowType(object.header.name, *table));
  }
  if (const auto* view = object.If<catalog::ViewDefinition>()) {
    return of_definition(*view, RowType(object.header.name, *view));
  }
  const auto& definition = object.As<catalog::TypeDefinition>();
  return of_definition(definition, StoredType(object, definition));
}

LogicalType BindType(optional_ptr<ClientContext> context,
                     const catalog::Object& object,
                     const std::vector<TypeArgument>& arguments,
                     QueryLocation location) {
  if (object.header.kind == catalog::Kind::Type &&
      catalog::IsBuiltin(object.header.oid) && !catalog::RemoteTypeOf(object)) {
    const auto& definition =
      static_cast<const catalog::BuiltinTypeDefinition&>(*object.definition);
    return definition.constructors.Bind(context, definition.type, arguments,
                                        location);
  }
  if (HasCollation(arguments)) {
    return Collated(
      context, BindType(context, object, WithoutCollation(arguments), location),
      arguments.back());
  }
  if (!arguments.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("type modifier is not allowed for type \"",
                            object.header.name, "\""),
                    CURSOR_POS(location.CursorPosition()));
  }
  return TypeOf(object);
}

}  // namespace duckdb
