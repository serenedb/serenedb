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

#include "server/function/serialization.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/overloads.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using Arguments = std::vector<std::unique_ptr<Expression>>;

constexpr auto kDefaultSchema =
  static_cast<catalog::Oid>(irs::pg::kPgCatalogSchema);

template<typename Function>
catalog::Oid SchemaOf(const Function& function) {
  const auto* builtin = BuiltinOf(function);
  return builtin ? builtin->header.parent : kDefaultSchema;
}

template<typename Function, typename Callback>
void Write(Serializer& serializer, catalog::Oid schema,
           const Function& function, const std::vector<LogicalType>& arguments,
           optional_ptr<FunctionData> bind_data, Callback* write,
           bool reads = false) {
  serializer.WriteProperty(501, "arguments", arguments);
  serializer.WriteProperty(502, "name", function.GetName());
  serializer.WritePropertyWithDefault(503, "schema", schema, kDefaultSchema);
  serializer.WritePropertyWithDefault(504, "named_arguments",
                                      function.GetNamedArguments());
  if (write || reads) {
    serializer.WriteObject(505, "function_data", [&](Serializer& object) {
      if (write) {
        write(object, bind_data, function);
      }
    });
  }
}

std::vector<LogicalType> LogicalTypes(const std::vector<LogicalType>& types,
                                      const Arguments& arguments) {
  auto logical = types;
  for (size_t i = 0; i < std::min(types.size(), arguments.size()); ++i) {
    if (!types[i].IsComplete()) {
      logical[i] = arguments[i]->GetReturnType();
    }
  }
  return logical;
}

template<typename Definition, typename Function>
ResolvedFunction<Function> Read(Deserializer& deserializer,
                                Arguments& arguments,
                                const LogicalType& return_type) {
  auto types =
    deserializer.ReadProperty<std::vector<LogicalType>>(501, "arguments");
  const auto name = deserializer.ReadProperty<Identifier>(502, "name");
  const auto schema =
    deserializer.ReadPropertyWithExplicitDefault<catalog::Oid>(503, "schema",
                                                               kDefaultSchema);
  auto names = deserializer.ReadPropertyWithDefault<std::vector<Identifier>>(
    504, "named_arguments");

  const catalog::Object* object = nullptr;
  catalog::Builtins::Get().Version().ForEachFunction(
    schema, name, [&](const catalog::ObjectPtr& candidate) {
      if (candidate->header.kind == Definition::kKind) {
        object = candidate.get();
      }
    });
  if (!object) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("function ", name, " does not exist"));
  }
  SDB_ENSURE(names.size() <= types.size(), "function ", name, " has ",
             types.size(), " arguments, but ", names.size(), " names");
  const auto positional = types.size() - names.size();
  auto given = ArgumentTypesOf(types);
  for (size_t i = 0; i < names.size(); ++i) {
    given[positional + i].name = names[i];
  }
  auto& context = deserializer.Get<ClientContext&>();
  const auto& functions = object->template As<Definition>().functions;
  std::unique_ptr<irs::pg::SqlErrorData> error;
  const auto chosen = ChooseOverload(context, name, functions, given, error);
  if (!chosen.IsValid()) {
    irs::ThrowSqlError(std::move(*error));
  }
  const auto& definition = functions.GetFunctionByOffset(chosen.GetIndex());

  ResolvedFunction<Function> resolved{.function = Function{definition}};
  auto& function = resolved.function;
  const bool has_bind_data = deserializer.ReadOptionalObject(
    505, "function_data", [&](Deserializer& data) {
      const auto read = function.GetDeserializeCallback();
      SDB_ENSURE(read, "function ", name, " can't read its bind data");
      function.SetLogicalArguments(LogicalTypes(types, arguments));
      function.SetLogicalReturnType(return_type.IsAggregateState()
                                      ? function.GetReturnType()
                                      : return_type);
      function.GetArguments() = std::move(types);
      function.SetNamedArguments(positional, std::move(names));

      data.Set<const LogicalType&>(return_type);
      absl::Cleanup unset_type = [&] { data.Unset<LogicalType>(); };
      data.Set<const Arguments&>(arguments);
      absl::Cleanup unset_arguments = [&] { data.Unset<const Arguments&>(); };
      resolved.bind_data = read(data, function);
    });
  if (!has_bind_data) {
    arguments.resize(std::min(arguments.size(), types.size()));
    resolved =
      FunctionBinder{context}.ResolveFunction(definition, arguments, names);
  }
  if (!function.GetReturnType().IsComplete()) {
    function.SetReturnType(return_type);
  }
  return resolved;
}

}  // namespace

void WriteFunction(Serializer& serializer, const BoundScalarFunction& function,
                   optional_ptr<FunctionData> bind_data) {
  Write(serializer, SchemaOf(function), function, function.GetArguments(),
        bind_data, function.GetSerializeCallback(),
        function.GetDeserializeCallback());
}

void WriteFunction(Serializer& serializer,
                   const BoundAggregateFunction& function,
                   optional_ptr<FunctionData> bind_data) {
  Write(serializer, kDefaultSchema, function,
        ArgumentsWithoutBindKeys(function), bind_data,
        function.GetSerializeCallback(), function.GetDeserializeCallback());
}

void WriteFunction(Serializer& serializer, const BoundWindowFunction& function,
                   optional_ptr<FunctionData> bind_data) {
  Write(serializer, kDefaultSchema, function, function.GetArguments(),
        bind_data, function.GetSerializeCallback());
}

void WriteFunction(Serializer& serializer, const BoundTableFunction& function,
                   optional_ptr<FunctionData> bind_data) {
  Write(serializer, SchemaOf(function), function, function.GetArguments(),
        bind_data, function.serialize);
}

std::unique_ptr<FunctionData> TakeReturnType(Deserializer& deserializer,
                                             BoundScalarFunction& function) {
  function.SetReturnType(deserializer.Get<const LogicalType&>());
  return nullptr;
}

ResolvedFunction<BoundScalarFunction> ReadScalarFunction(
  Deserializer& deserializer, Arguments& arguments,
  const LogicalType& return_type) {
  return Read<catalog::ScalarFunctionDefinition, BoundScalarFunction>(
    deserializer, arguments, return_type);
}

ResolvedFunction<BoundAggregateFunction> ReadAggregateFunction(
  Deserializer& deserializer, Arguments& arguments,
  const LogicalType& return_type) {
  return Read<catalog::AggregateDefinition, BoundAggregateFunction>(
    deserializer, arguments, return_type);
}

}  // namespace duckdb
