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

#include "catalog/secret.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstddef>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>

#include "catalog/builtin.h"
#include "catalog/transactions.h"
#include "catalog/view.h"
#include "pg/connection_context.h"

namespace sdb::catalog {
namespace {

const SecretProvider& ProviderOf(std::string_view type,
                                 std::string_view provider) {
  const auto* object = Builtins::Get().Find(Kind::SecretType, type);
  if (!object) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("Secret type \"", type, "\" not found"));
  }
  const auto& providers = object->As<SecretTypeDefinition>().providers;
  if (provider.empty()) {
    return providers.front();
  }
  const auto found =
    absl::c_find_if(providers, [&](const SecretProvider& candidate) {
      return candidate.name == provider;
    });
  if (found == providers.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("Secret provider \"", provider,
                            "\" not found for type \"", type, "\""));
  }
  return *found;
}

SecretValues::Ptr Fetch(duckdb::ClientContext* context,
                        duckdb::CreateSecretInput input) {
  const auto& provider = ProviderOf(input.type, input.provider);
  if (context) {
    return provider.create(*context, input);
  }
  const auto system = CreateClientContext();
  SecretValues::Ptr values;
  system->RunFunctionInTransaction(
    [&] { values = provider.create(*system, input); });
  return values;
}

duckdb::CreateSecretInput InputOf(const Object& secret) {
  const auto& definition = secret.As<SecretDefinition>();
  duckdb::CreateSecretInput input{
    .type{definition.type},
    .provider{definition.provider},
    .name{secret.header.name},
    .scope = definition.scope,
  };
  for (const auto& [option, value] : definition.options) {
    input.options.emplace(option, value);
  }
  return input;
}

std::optional<size_t> MatchedLength(const std::vector<std::string>& scope,
                                    std::string_view path) {
  if (scope.empty()) {
    return 0;
  }
  std::optional<size_t> longest;
  for (const auto& prefix : scope) {
    if (path.starts_with(prefix)) {
      longest = std::max(longest.value_or(0), prefix.size());
    }
  }
  return longest;
}

}  // namespace

SecretValues::Ptr SecretValues::Known() const {
  absl::ReaderMutexLock lock{_mutex};
  return _values;
}

SecretValues::Ptr SecretValues::Get(duckdb::ClientContext* context,
                                    const Object& secret) {
  if (auto known = Known()) {
    return known;
  }
  absl::MutexLock lock{_mutex};
  if (!_values) {
    _values = Fetch(context, InputOf(secret));
  }
  return _values;
}

SecretValues::Ptr SecretValues::Renew(duckdb::ClientContext* context,
                                      const Object& secret,
                                      const duckdb::KeyValueSecret& seen) {
  absl::MutexLock lock{_mutex};
  if (_values.get() != &seen) {
    return _values;
  }
  duckdb::Value options;
  if (!seen.TryGetValue("refresh_info", options)) {
    return _values;
  }
  duckdb::CreateSecretInput input{
    .type = seen.GetType(),
    .provider = seen.GetProvider(),
    .name = seen.GetName(),
    .scope = seen.GetScope(),
  };
  const auto& children = duckdb::StructValue::GetChildren(options);
  for (size_t i = 0; i != children.size(); ++i) {
    input.options.emplace(
      duckdb::StructType::GetChildName(options.type(), i).GetIdentifierName(),
      children[i]);
  }
  try {
    _values = Fetch(context, std::move(input));
  } catch (const std::exception& ex) {
    auto error = irs::pg::ToSqlError(ex);
    error.errmsg = absl::StrCat(
      "Exception thrown while trying to refresh secret \"", secret.header.name,
      "\". To fix this, please recreate or remove the secret and try again. "
      "Error: '",
      error.errmsg, "'");
    THROW_SQL_ERROR_FROM_DATA(std::move(error));
  }
  return _values;
}

ObjectPtr FindSecret(duckdb::ClientContext* context, SecretsOf whose,
                     std::string_view type, std::string_view path) {
  if (whose == SecretsOf::Nobody) {
    return nullptr;
  }
  ObjectPtr best;
  size_t longest = 0;
  const auto look = [&](const CatalogVersion& version) {
    version.ForEachIn(
      0, NameSet::Secrets, [&](std::string_view, const ObjectPtr& object) {
        const auto& definition = object->As<SecretDefinition>();
        if (definition.type != type) {
          return;
        }
        const auto length = MatchedLength(definition.scope, path);
        if (length && (!best || *length > longest)) {
          best = object;
          longest = *length;
        }
      });
  };
  if (!context) {
    look(*Transactions::Get().Published());
    return best;
  }
  const auto& view = context->View();
  if (whose == SecretsOf::Session) {
    look(view.Session());
  }
  look(view.Stored());
  return best;
}

ObjectPtr FindSecretByName(duckdb::ClientContext& context, SecretsOf whose,
                           std::string_view name) {
  if (whose == SecretsOf::Nobody) {
    return nullptr;
  }
  const NameView key{.set = NameSet::Secrets, .name = name};
  const auto& view = context.View();
  if (whose == SecretsOf::Session) {
    if (const auto oid = view.Session().Find(key)) {
      return view.Session().Find(oid);
    }
  }
  const auto oid = view.Stored().Find(key);
  return oid ? view.Stored().Find(oid) : nullptr;
}

ObjectPtr GetSecretByName(duckdb::ClientContext& context, SecretsOf whose,
                          std::string_view name) {
  if (auto secret = FindSecretByName(context, whose, name)) {
    return secret;
  }
  if (whose == SecretsOf::Session) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("secret \"", name, "\" does not exist"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
    ERR_MSG("persistent secret \"", name, "\" does not exist"),
    ERR_HINT("A secret belongs to its session unless it was created with "
             "CREATE PERSISTENT SECRET."));
}

SecretValues::Ptr ValuesOf(duckdb::ClientContext* context,
                           const Object& secret) {
  return secret.RunningAs<SecretValues>().Get(context, secret);
}

SecretValues::Ptr ListedValuesOf(const Object& secret) {
  if (auto known = secret.RunningAs<SecretValues>().Known()) {
    return known;
  }
  const auto& definition = secret.As<SecretDefinition>();
  auto values = std::make_shared<duckdb::KeyValueSecret>(
    definition.scope, duckdb::Identifier{definition.type},
    duckdb::Identifier{definition.provider},
    duckdb::Identifier{secret.header.name});
  for (const auto& [option, value] : definition.options) {
    values->secret_map.emplace(option, value);
  }
  for (const auto& option : definition.redacted) {
    values->redact_keys.emplace(option);
  }
  return values;
}

SecretDefinition BindSecret(std::string_view type, std::string_view provider,
                            std::vector<std::string> scope,
                            const Options& options) {
  SecretDefinition definition;
  definition.type = absl::AsciiStrToLower(type);
  const auto& chosen =
    ProviderOf(definition.type, absl::AsciiStrToLower(provider));
  definition.provider = chosen.name;
  definition.scope = std::move(scope);
  for (const auto& [name, value] : options) {
    const auto parameter = chosen.parameters.find(absl::AsciiStrToLower(name));
    if (parameter == chosen.parameters.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Unknown parameter \"", name, "\" for secret type \"",
                definition.type, "\" with ",
                provider.empty() ? "default provider" : "provider", " \"",
                definition.provider, "\""));
    }
    std::string error;
    auto cast = value.DefaultTryCastAs(parameter->second, &error);
    if (!cast) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Failed to cast option \"", name, "\" to type '",
                              parameter->second.ToString(), "': '", error,
                              "'"));
    }
    definition.options.emplace(parameter->first.GetIdentifierName(),
                               std::move(*cast));
  }
  return definition;
}

ObjectPtr MakeSecret(duckdb::ClientContext& context, Header header,
                     SecretDefinition definition) {
  auto options = std::make_shared<SecretDefinition>(std::move(definition));
  auto secret =
    std::make_shared<Object>(std::move(header), options, nullptr);
  auto values = Fetch(&context, InputOf(*secret));
  options->scope = values->GetScope();
  options->redacted.clear();
  for (const auto& [option, value] : options->options) {
    if (values->redact_keys.contains(option)) {
      options->redacted.push_back(option);
    }
  }
  secret->running = std::make_shared<SecretValues>(std::move(values));
  return secret;
}

}  // namespace sdb::catalog
