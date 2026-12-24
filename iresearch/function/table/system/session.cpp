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

#include <absl/algorithm/container.h>

#include <magic_enum/magic_enum.hpp>
#include <tuple>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/secret.h"
#include "catalog/view.h"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/prepared_statement_data.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

bool FlagOf(const TableFunctionBindInput& input, std::string_view name,
            bool otherwise = false) {
  const auto it = input.named_parameters.find(name);
  if (it == input.named_parameters.end()) {
    return otherwise;
  }
  if (it->second.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Cannot use NULL as argument for ", name));
  }
  return BooleanValue::Get(it->second);
}

struct SecretsBindData final : TableFunctionData {
  SecretDisplayType display = SecretDisplayType::REDACTED;
};

std::unique_ptr<FunctionData> BindSecrets(ClientContext& context,
                                          TableFunctionBindInput& input) {
  auto result = std::make_unique<SecretsBindData>();
  if (!FlagOf(input, "redact", true)) {
    if (!Settings::Get<AllowUnredactedSecretsSetting>(context)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                      ERR_MSG("Displaying unredacted secrets is disabled"));
    }
    result->display = SecretDisplayType::UNREDACTED;
  }
  return result;
}

struct ListedSecret {
  const catalog::SecretDefinition& Definition() const {
    return object->As<catalog::SecretDefinition>();
  }

  const catalog::Object* object = nullptr;
  SecretDisplayType display = SecretDisplayType::REDACTED;
};

constexpr std::tuple kSecretColumns{
  Col{"name",
      [](const auto& row) -> const auto& { return row.object->header.name; }},
  Col{"type",
      [](const auto& row) -> const auto& { return row.Definition().type; }},
  Col{"provider",
      [](const auto& row) -> const auto& { return row.Definition().provider; }},
  Col{"persistent",
      [](const auto& row) {
        return !catalog::IsSession(row.object->header.oid);
      }},
  Col{"scope",
      [](const auto& row) -> const auto& { return row.Definition().scope; }},
  Col{"secret_string",
      [](const auto& row) {
        return catalog::ListedValuesOf(*row.object)->ToString(row.display);
      }},
};

ListedRows<ListedSecret> ListSecrets(ClientContext& context,
                                     TableFunctionInitInput& input) {
  const auto display = input.bind_data->Cast<SecretsBindData>().display;
  std::vector<ListedSecret> rows;
  const auto add = [&](std::string_view, const catalog::ObjectPtr& secret) {
    rows.push_back({secret.get(), display});
  };
  const auto& view = context.View();
  view.Session().ForEachIn(0, catalog::NameSet::Secrets, add);
  view.Stored().ForEachIn(0, catalog::NameSet::Secrets, add);
  return rows;
}

struct WhichSecretBindData final : TableFunctionData {
  std::string path;
  std::string type;
};

std::unique_ptr<FunctionData> BindWhichSecret(ClientContext&,
                                              TableFunctionBindInput& input) {
  auto result = std::make_unique<WhichSecretBindData>();
  result->path = input.inputs[0].ToString();
  result->type = input.inputs[1].ToString();
  return result;
}

constexpr std::tuple kWhichSecretColumns{
  Col{"name",
      [](const auto& row) -> const auto& { return row->header.name; }},
  Col{"persistent",
      [](const auto& row) -> std::string_view {
        return catalog::IsSession(row->header.oid) ? "TEMPORARY" : "PERSISTENT";
      }},
};

ListedRows<catalog::ObjectPtr> ListWhichSecret(ClientContext& context,
                                               TableFunctionInitInput& input) {
  const auto& data = input.bind_data->Cast<WhichSecretBindData>();
  std::vector<catalog::ObjectPtr> rows;
  if (auto secret = catalog::FindSecret(&context, catalog::SecretsOf::Session,
                                        data.type, data.path)) {
    rows.push_back(std::move(secret));
  }
  return rows;
}

struct ListedSecretType {
  const catalog::Object* object = nullptr;
  const catalog::SecretTypeDefinition* definition = nullptr;
};

template<typename Each>
void ForEachSecretType(Each&& each) {
  catalog::Builtins::Get().Version().ForEachIn(
    0, catalog::NameSet::SecretTypes,
    [&](std::string_view, const catalog::ObjectPtr& type) {
      each(*type, type->As<catalog::SecretTypeDefinition>());
    });
}

constexpr std::tuple kSecretTypeColumns{
  Col{"type",
      [](const auto& row) -> const auto& { return row.object->header.name; }},
  Col{"default_provider",
      [](const auto& row) -> const auto& {
        return row.definition->providers.front().name;
      }},
  Col{"extension",
      [](const auto& row) -> const auto& { return row.definition->module; }},
};

ListedRows<ListedSecretType> ListSecretTypes(ClientContext&,
                                             TableFunctionInitInput&) {
  std::vector<ListedSecretType> rows;
  ForEachSecretType([&](const catalog::Object& object,
                        const catalog::SecretTypeDefinition& definition) {
    rows.push_back({&object, &definition});
  });
  return rows;
}

struct ListedSecretParameter {
  const std::string* type = nullptr;
  const std::string* provider = nullptr;
  std::string_view name;
  const LogicalType* parameter_type = nullptr;
};

constexpr std::tuple kSecretParameterColumns{
  Col{"type", &ListedSecretParameter::type},
  Col{"provider", &ListedSecretParameter::provider},
  Col{"name", &ListedSecretParameter::name},
  Col{"parameter_type",
      [](const auto& row) { return row.parameter_type->ToString(); }},
  Col{"description",
      [](const auto&) { return std::optional<std::string_view>{}; }},
};

ListedRows<ListedSecretParameter> ListSecretParameters(
  ClientContext&, TableFunctionInitInput&) {
  std::vector<ListedSecretParameter> rows;
  ForEachSecretType([&](const catalog::Object& object,
                        const catalog::SecretTypeDefinition& definition) {
    for (const auto& provider : definition.providers) {
      for (const auto& [name, type] : provider.parameters) {
        rows.push_back({&object.header.name, &provider.name, name, &type});
      }
    }
  });
  return rows;
}

struct ListedStatement {
  const std::string* name = nullptr;
  const PreparedStatementData* plan = nullptr;
};

std::optional<std::vector<std::string>> ParametersOf(
  const ListedStatement& row) {
  if (row.plan->unbound_statement->named_param_map.empty()) {
    return std::nullopt;
  }
  return std::vector(row.plan->properties.parameter_count,
                     LogicalType{LogicalTypeId::UNKNOWN}.ToString());
}

std::optional<std::vector<std::string>> ResultsOf(const ListedStatement& row) {
  const auto& plan = *row.plan;
  std::vector<std::string> types;
  if (plan.properties.return_type == StatementReturnType::CHANGED_ROWS) {
    types.emplace_back("BIGINT");
    return types;
  }
  if (plan.properties.return_type != StatementReturnType::QUERY_RESULT ||
      !plan.physical_plan) {
    return std::nullopt;
  }
  for (const auto& type : plan.physical_plan->Root().GetTypes()) {
    types.push_back(type.ToString());
  }
  return types;
}

constexpr std::tuple kStatementColumns{
  Col{"name", &ListedStatement::name},
  Col{"statement",
      [](const auto& row) { return row.plan->unbound_statement->ToString(); }},
  Col{"parameter_types", ParametersOf},
  Col{"result_types", ResultsOf},
};

ListedRows<ListedStatement> ListStatements(ClientContext& context,
                                           TableFunctionInitInput&) {
  std::vector<ListedStatement> rows;
  for (const auto& [name, statement] :
       context.client_data->prepared_statements) {
    rows.push_back({&name, statement->plan.get()});
  }
  return rows;
}

struct SettingsBindData final : TableFunctionData {
  bool debug = false;
  bool deprecated = false;
};

std::unique_ptr<FunctionData> BindSettings(ClientContext&,
                                           TableFunctionBindInput& input) {
  auto result = std::make_unique<SettingsBindData>();
  result->debug = FlagOf(input, "debug");
  result->deprecated = FlagOf(input, "deprecated");
  return result;
}

struct ListedSetting {
  std::string_view name;
  Value value;
  const ConfigurationOption* option = nullptr;
  SettingScope scope = SettingScope::GLOBAL;
  std::vector<std::string_view> aliases;
};

constexpr std::tuple kSettingColumns{
  Col{"name", &ListedSetting::name},
  Col{"value",
      [](ClientContext& context, const auto& row) {
        return Settings::FormatDisplayValue(context, row.value);
      },
      [] { return LogicalType(LogicalType::VARCHAR); }},
  Col{"description", [](const auto& row) { return row.option->description; }},
  Col{"input_type",
      [](const auto& row) { return row.option->type.ToString(); }},
  Col{"scope", [](const auto& row) { return magic_enum::enum_name(row.scope); }},
  Col{"aliases", &ListedSetting::aliases},
  Col{"typed_value",
      [](ClientContext& context, const auto& row) {
        return row.value.CastAs(context, LogicalType::VARIANT());
      },
      &LogicalType::VARIANT},
};

ListedRows<ListedSetting> ListSettings(ClientContext& context,
                                       TableFunctionInitInput& input) {
  const auto& data = input.bind_data->Cast<SettingsBindData>();
  const auto& role = catalog::RunRole(context, input.scope);
  irs::containers::FlatHashMap<std::string_view, std::vector<std::string_view>>
    aliases;
  for (const auto& [alias, name] : DBConfig::GetAliases()) {
    aliases[name].push_back(alias);
  }
  std::vector<ListedSetting> rows;
  for (const auto& option : DBConfig::GetOptions()) {
    if (data.debug != option.is_debug ||
        data.deprecated != option.is_deprecated ||
        !Settings::IsVisible(role, option.name)) {
      continue;
    }
    ListedSetting row{
      .name = option.name,
      .value = Value{option.type},
      .option = &option,
      .scope = option.scope == SettingScopeTarget::LOCAL_ONLY
                 ? SettingScope::LOCAL
                 : SettingScope::GLOBAL,
      .aliases = {},
    };
    if (const auto found =
          Settings::Read(context, input.scope, option, row.value)) {
      row.scope = found.GetScope();
    }
    if (const auto it = aliases.find(option.name); it != aliases.end()) {
      for (const auto alias : it->second) {
        rows.push_back(row);
        rows.back().name = alias;
      }
      row.aliases = std::move(it->second);
    }
    rows.push_back(std::move(row));
  }
  absl::c_sort(rows, [](const ListedSetting& x, const ListedSetting& y) {
    return x.name < y.name;
  });
  return rows;
}

struct ListedVariable {
  Identifier name;
  Value value;
};

constexpr std::tuple kVariableColumns{
  Col{"name", &ListedVariable::name},
  Col{"value", [](const auto& row) { return row.value.ToString(); }},
  Col{"type", [](const auto& row) { return row.value.type().ToString(); }},
};

ListedRows<ListedVariable> ListVariables(ClientContext& context,
                                         TableFunctionInitInput&) {
  const auto& variables = context.config.user_variables;
  std::vector<ListedVariable> rows;
  rows.reserve(variables.size());
  for (const auto& [name, value] : variables) {
    rows.push_back({name, value});
  }
  return rows;
}

}  // namespace

TableFunction SdbSecrets() {
  auto function =
    ListingFunction<kSecretColumns, ListSecrets, BindSecrets>("sdb_secrets");
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("redact", LogicalType::BOOLEAN);
  });
  function.required_capability = RoleCapability::Superuser;
  return function;
}

TableFunction WhichSecret() {
  auto function =
    ListingFunction<kWhichSecretColumns, ListWhichSecret, BindWhichSecret>(
      "which_secret", FunctionSignature{}
                        .AddPositionalOnly("path", LogicalType::VARCHAR)
                        .AddPositionalOnly("type", LogicalType::VARCHAR));
  function.required_capability = RoleCapability::Superuser;
  return function;
}

TableFunction SdbSecretTypes() {
  return ListingFunction<kSecretTypeColumns, ListSecretTypes>(
    "sdb_secret_types");
}

TableFunction SdbSecretTypeParameters() {
  return ListingFunction<kSecretParameterColumns, ListSecretParameters>(
    "sdb_secret_type_parameters");
}

TableFunction SdbPreparedStatements() {
  return ListingFunction<kStatementColumns, ListStatements>(
    "sdb_prepared_statements");
}

TableFunction SdbSettings() {
  auto function =
    ListingFunction<kSettingColumns, ListSettings, BindSettings>(
      "sdb_settings");
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("debug", LogicalType::BOOLEAN)
      .Add("deprecated", LogicalType::BOOLEAN);
  });
  return function;
}

TableFunction SdbVariables() {
  return ListingFunction<kVariableColumns, ListVariables>("sdb_variables");
}

}  // namespace duckdb
