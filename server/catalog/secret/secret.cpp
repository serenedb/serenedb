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

#include "server/catalog/secret/secret.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <algorithm>
#include <cstddef>
#include <optional>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/remote_parent_folder.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/view.hpp"
#include "server/remote/cloud/refresh.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::catalog {
namespace {

constexpr std::string_view kPersistentHint =
  "A secret belongs to its session unless it was created with CREATE "
  "PERSISTENT SECRET.";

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

SecretValues::Ptr Fetch(duckdb::ClientContext* context, std::string_view name,
                        SecretDefinition definition, bool creating = false) {
  const auto& provider = ProviderOf(definition.type, definition.provider);
  duckdb::CreateSecretInput input{
    .type{std::move(definition.type)},
    .provider{std::move(definition.provider)},
    .name{name},
    .scope = std::move(definition.scope),
    .options = std::move(definition.options),
    .creating = creating,
  };
  if (context) {
    return provider.create(*context, input);
  }
  const duckdb::Connection system;
  SecretValues::Ptr values;
  system.context->RunFunctionInTransaction(
    [&] { values = provider.create(*system.context, input); });
  return values;
}

bool SameValues(const duckdb::KeyValueSecret& lhs,
                const duckdb::KeyValueSecret& rhs) {
  return absl::c_equal(
    lhs.secret_map, rhs.secret_map, [](const auto& left, const auto& right) {
      return left.first == right.first &&
             duckdb::Value::NotDistinctFrom(left.second, right.second);
    });
}

bool Serves(std::string_view scope, std::string_view path) {
  if (!path.starts_with(scope)) {
    return false;
  }
  constexpr std::string_view kSchemeEnd = "://";
  const auto scheme = scope.find(kSchemeEnd);
  if (scheme == std::string_view::npos || scheme == 0) {
    return true;
  }
  constexpr std::string_view kAuthorityEnd = "/?#";
  const auto authority = scope.substr(scheme + kSchemeEnd.size());
  return authority.empty() ||
         authority.find_first_of(kAuthorityEnd) != std::string_view::npos ||
         path.size() == scope.size() ||
         kAuthorityEnd.contains(path[scope.size()]);
}

}  // namespace

void AddTextOptions(duckdb::named_parameter_type_map_t& parameters,
                    std::span<const std::string_view> names) {
  for (const auto name : names) {
    parameters.emplace(name, duckdb::LogicalType::VARCHAR);
  }
}

std::optional<size_t> MatchedLength(std::span<const std::string> scope,
                                    std::string_view path) {
  if (scope.empty()) {
    return 0;
  }
  std::optional<size_t> longest;
  for (const auto& prefix : scope) {
    if (Serves(prefix, path)) {
      longest = std::max(longest.value_or(0), prefix.size());
    }
  }
  return longest;
}

void LogRenewed(const duckdb::ClientContext* context,
                const duckdb::KeyValueSecret& renewed) {
  const auto logger = context ? context->logger : duckdb::Logger::Of(nullptr);
  DUCKDB_LOG_DEBUG(logger, "Successfully refreshed secret: %s, new key_id: %s",
                   duckdb::SQLQuotedIdentifier::ToString(renewed.GetName()),
                   renewed.TryGetValue("key_id").ToString());
}

SecretValues::Ptr SecretValues::Known() const {
  absl::ReaderMutexLock lock{_mutex};
  return _values;
}

SecretValues::Ptr SecretValues::Fetched(const duckdb::KeyValueSecret* seen,
                                        absl::FunctionRef<Ptr()> fetch) {
  const auto account = duckdb::TaskScheduler::CurrentAccount();
  const duckdb::InterruptFlag interrupted{
    account ? &account->interrupts : nullptr, _mutex};
  {
    absl::MutexLock lock{_mutex};
    irs::cloud::AwaitFetched(_mutex, _fetching, interrupted);
    if (_values.get() != seen) {
      return _values;
    }
    _fetching = true;
  }
  Ptr fetched;
  absl::Cleanup store = [&] {
    absl::MutexLock lock{_mutex};
    _fetching = false;
    if (fetched) {
      _values = fetched;
    }
  };
  {
    const duckdb::TaskScheduler::BlockingScope blocking;
    fetched = fetch();
  }
  return fetched;
}

SecretValues::Ptr SecretValues::Get(duckdb::ClientContext* context,
                                    const Object& secret) {
  auto known = Known();
  if (known && !known->pending) {
    return RenewInTime(std::move(known),
                       [&](const duckdb::KeyValueSecret& seen) {
                         return Renew(context, secret, seen);
                       });
  }
  return Fetched(known.get(), [&] {
    return Fetch(context, secret.header.name, secret.As<SecretDefinition>());
  });
}

SecretValues::Ptr SecretValues::Renew(duckdb::ClientContext* context,
                                      const Object& secret,
                                      const duckdb::KeyValueSecret& seen) {
  duckdb::Value refresh;
  if (!seen.TryGetValue("refresh_info", refresh)) {
    return Known();
  }
  return Fetched(&seen, [&] {
    try {
      Options options;
      const auto& children = duckdb::StructValue::GetChildren(refresh);
      for (size_t i = 0; i != children.size(); ++i) {
        options.emplace(duckdb::StructType::GetChildName(refresh.type(), i)
                          .GetIdentifierName(),
                        children[i]);
      }
      auto renewed = Fetch(context, secret.header.name,
                           BindSecret(seen.GetType(), seen.GetProvider(),
                                      seen.GetScope(), options));
      if (SameValues(*renewed, seen)) {
        renewed = Known();
      } else {
        LogRenewed(context, *renewed);
      }
      renewed->WaitWithRenewal();
      return renewed;
    } catch (const irs::SqlError& ex) {
      auto error = ex.Error();
      error.errmsg = absl::StrCat(
        "Exception thrown while trying to refresh secret \"",
        secret.header.name,
        "\". To fix this, please recreate or remove the secret and try again. "
        "Error: '",
        error.errmsg, "'");
      irs::ThrowSqlError(std::move(error));
    }
  });
}

SecretValues::Ptr RenewInTime(
  SecretValues::Ptr known,
  absl::FunctionRef<SecretValues::Ptr(const duckdb::KeyValueSecret& seen)>
    renew) {
  if (!known->ClaimRenewal()) {
    return known;
  }
  try {
    if (auto renewed = renew(*known)) {
      return renewed;
    }
  } catch (const irs::SqlError&) {
    if (known->Expiration() <= absl::Now()) {
      throw;
    }
  }
  return known;
}

ObjectPtr FindSecret(duckdb::ClientContext* context, SecretsOf whose,
                     std::string_view type, std::string_view path) {
  if (whose == SecretsOf::Nobody) {
    return nullptr;
  }
  const ObjectPtr* best = nullptr;
  size_t longest = 0;
  const auto look = [&](const CatalogVersion& version) {
    version.ForEachIn(
      0, NameSet::Secrets, [&](std::string_view, const ObjectPtr& object) {
        const auto& definition = object->As<SecretDefinition>();
        if (definition.type != type) {
          return;
        }
        const auto length = MatchedLength(definition.scope, path);
        if (length && (!best || *length > longest) &&
            (whose != SecretsOf::Granted ||
             ConnectionContext::Get(*context).MayUse(*object))) {
          best = &object;
          longest = *length;
        }
      });
  };
  const auto stored =
    context ? ConnectionContext::Get(*context).Transaction().SecretsNow()
            : Transactions::Get().Published();
  if (!context) {
    SDB_PARK_ONCE_ON_FAILURE("pause_secret_lookup_outside_sessions");
  } else if (whose == SecretsOf::Session) {
    look(ConnectionContext::Get(*context).View().Session());
  }
  look(*stored);
  return best ? *best : nullptr;
}

ObjectPtr FindSecretByName(duckdb::ClientContext& context, SecretsOf whose,
                           std::string_view name) {
  if (whose == SecretsOf::Nobody) {
    return nullptr;
  }
  const NameView key{.set = NameSet::Secrets, .name = name};
  const auto find = [&](const CatalogVersion& version) {
    const auto& secret = version.Find(version.Find(key));
    if (auto* uses = ConnectionContext::Get(context).Uses()) {
      uses->NoteName(version, key, secret ? secret->header.oid : 0);
      if (secret) {
        uses->NoteObject(*secret);
      }
    }
    return secret;
  };
  const auto& view = ConnectionContext::Get(context).View();
  if (whose == SecretsOf::Session) {
    if (auto secret = find(view.Session())) {
      return secret;
    }
  }
  return find(view.Stored());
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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("persistent secret \"", name, "\" does not exist"),
                  ERR_HINT(kPersistentHint));
}

bool MayUseSecretFor(duckdb::ClientContext& context, const RoleAccess& role,
                     std::string_view path) {
  if (!duckdb::FileSystem::IsRemoteFile(path) ||
      duckdb::HasRemoteParentFolder(path)) {
    return false;
  }
  auto& connection = ConnectionContext::Get(context);
  bool found = false;
  connection.Transaction().SecretsNow()->ForEachIn(
    0, NameSet::Secrets, [&](std::string_view, const ObjectPtr& secret) {
      const auto& scope = secret->As<SecretDefinition>().scope;
      if (found || MatchedLength(scope, path).value_or(0) == 0 ||
          !Check(connection.View(), role, *secret, AclMode::Usage)) {
        return;
      }
      found = true;
      if (auto* uses = connection.Uses()) {
        uses->NoteObject(*secret);
        uses->NoteRight(role, *secret, AclMode::Usage);
      }
    });
  return found;
}

std::string WhySecretIsUnused(duckdb::ClientContext* context,
                              std::span<const char* const> types,
                              std::string_view path) {
  if (!context || ConnectionContext::Get(*context).SecretsFor(path) !=
                    SecretsOf::InstanceOnly) {
    return {};
  }
  const bool has_own = absl::c_any_of(types, [&](std::string_view type) {
    const auto secret = FindSecret(context, SecretsOf::Session, type, path);
    return secret && IsSession(secret->header.oid);
  });
  return has_own ? absl::StrCat(
                     "\n* What runs with the rights of its owner, such as "
                     "a view, uses only persistent secrets. ",
                     kPersistentHint)
                 : std::string{};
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
    const auto parameter = chosen.parameters.find(name);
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Failed to cast option \"", name, "\" to type '",
                parameter->second.ToString(), "': '", error, "'"));
    }
    definition.options.emplace(parameter->first.GetIdentifierName(),
                               std::move(*cast));
  }
  return definition;
}

ObjectPtr MakeSecret(duckdb::ClientContext& context, Header header,
                     SecretDefinition definition) {
  auto values = Fetch(&context, header.name, definition, /*creating=*/true);
  definition.scope = values->GetScope();
  for (const auto& [option, value] : definition.options) {
    if (values->redact_keys.contains(option)) {
      definition.redacted.push_back(option);
    }
  }
  return std::make_shared<Object>(
    std::move(header),
    std::make_shared<SecretDefinition>(std::move(definition)),
    std::make_shared<SecretValues>(std::move(values)));
}

}  // namespace sdb::catalog
