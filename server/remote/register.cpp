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

#include "server/remote/register.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <string>
#include <tuple>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/function/table_function.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/query_log.hpp"
#include "server/remote/scan.hpp"

namespace sdb::catalog {
namespace {

struct ClearedServer final : duckdb::TableFunctionData {
  std::string name;
};

struct ClearState final : duckdb::GlobalTableFunctionState {
  bool done = false;
};

std::unique_ptr<duckdb::FunctionData> BindClear(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  std::ignore = duckdb::BindSuccess(context, input, types, names);
  auto data = std::make_unique<ClearedServer>();
  if (!input.inputs.empty() && !input.inputs.front().IsNull()) {
    data->name = duckdb::StringValue::Get(input.inputs.front());
  }
  return data;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitClear(
  duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
  return std::make_unique<ClearState>();
}

void Clear(duckdb::ClientContext& context, duckdb::TableFunctionInput& input,
           duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<ClearState>(*input.global_state);
  if (std::exchange(state.done, true)) {
    return;
  }
  auto lookup = SessionLookup(context);
  if (const auto& name =
        irs::utils::downCast<ClearedServer>(*input.bind_data).name;
      !name.empty()) {
    const duckdb::QualifiedName asked{duckdb::Identifier{name}};
    const auto& server =
      lookup.Get(NameSet::Places, {.name = asked, .use = AclMode::Usage});
    if (server.header.kind != Kind::Server) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("\"", name, "\" is not a foreign server"));
    }
    server.RunningAs<RunningServer>().Forget();
  } else {
    const auto forget = [&](std::string_view, const ObjectPtr& place) {
      if (place->header.kind == Kind::Server && lookup.Sees(*place)) {
        place->RunningAs<RunningServer>().Forget();
      }
    };
    const auto& view = lookup.View();
    view.Stored().ForEachIn(0, NameSet::Places, forget);
    view.Session().ForEachIn(0, NameSet::Places, forget);
  }
  output.data[0].Append(duckdb::Value::BOOLEAN(true));
  output.SetChildCardinality(1);
}

void AddSourceSecret(duckdb::BuiltinFunctions& loader, const SourceKind& kind) {
  duckdb::named_parameter_type_map_t parameters;
  for (const auto& option : kind.options) {
    if (option.in_secret) {
      parameters.emplace(option.name, option.type);
      if (!option.alias.empty()) {
        parameters.emplace(option.alias, option.type);
      }
    }
  }
  if (parameters.empty()) {
    return;
  }
  auto type = std::make_shared<SecretTypeDefinition>();
  type->module = kind.name;
  type->providers.emplace_back("config", &CreateSourceSecret,
                               std::move(parameters));
  loader.Add(Kind::SecretType, kind.secret_type, std::move(type));
}

std::optional<RemotePath> DirectorySchema(const Options& options) {
  const auto it = options.find("schema");
  return RemotePath{it == options.end() ? "public"
                                        : duckdb::StringValue::Get(it->second)};
}

Options DirectoryOptions(std::string_view attached) {
  Options options;
  options.emplace("path", duckdb::Value{std::string{attached}});
  return options;
}

std::span<const SourceOption> OptionsOfDirectory() {
  static const SourceOption kOptions[] = {
    {.name = "path", .type = duckdb::LogicalType::VARCHAR},
    {.name = "database", .type = duckdb::LogicalType::VARCHAR},
    {.name = "schema", .type = duckdb::LogicalType::VARCHAR},
  };
  return kOptions;
}

}  // namespace

std::unique_ptr<duckdb::KeyValueSecret> CreateSourceSecret(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  const auto& kind = *FindSourceKind(input.type);
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    input.scope, input.type, input.provider, input.name);
  for (const auto& [name, value] : input.options) {
    const auto& option = *FindSourceOption(kind, name);
    const duckdb::Identifier known{option.name};
    secret->secret_map[known] = value;
    if (option.password) {
      secret->redact_keys.insert(known);
    }
  }
  return secret;
}

void AddSource(duckdb::BuiltinFunctions& loader, SourceKind kind) {
  const auto name = absl::StrCat(kind.name, "_fdw");
  const auto wrapper =
    absl::c_find_if(pg::kForeignDataWrappers,
                    [&](const auto& known) { return known.name == name; });
  SDB_ASSERT(wrapper != pg::kForeignDataWrappers.end());
  auto definition = std::make_shared<WrapperDefinition>();
  definition->source = std::move(kind);
  loader.Add(Kind::Wrapper, name, definition, static_cast<Oid>(wrapper->oid));
  AddSourceSecret(loader, definition->source);
  if (definition->source.dialect) {
    RegisterRemoteFunctions(loader, definition->source);
  }
}

void RegisterSources(duckdb::BuiltinFunctions& loader) {
  AddSource(loader, {
                      .name = "serenedb",
                      .options = OptionsOfDirectory(),
                      .default_namespace = DirectorySchema,
                      .parse = DirectoryOptions,
                    });
  duckdb::TableFunctionSet clear{"sdb_clear_server_cache"};
  clear.AddFunction(duckdb::TableFunction{{}, Clear, BindClear, InitClear});
  clear.AddFunction(duckdb::TableFunction{
    {duckdb::LogicalType::VARCHAR}, Clear, BindClear, InitClear});
  loader.AddFunction(std::move(clear));
}

void RegisterSourceLogs(duckdb::LogManager& logs) {
  logs.RegisterLogType<remote::PostgresQueryLog>();
  logs.RegisterLogType<remote::ClickHouseQueryLog>();
  logs.RegisterLogType<duckdb::IcebergLogType>();
}

}  // namespace sdb::catalog
