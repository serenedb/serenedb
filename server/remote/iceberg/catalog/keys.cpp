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

#include "server/remote/iceberg/catalog/keys.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <utility>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::remote {
namespace {

using Values = decltype(duckdb::KeyValueSecret::secret_map);

enum class Storage : uint8_t {
  S3,
  Gcs,
  Azure,
};

struct StorageKind {
  std::string_view type;
  std::string_view provider;
  std::span<const std::string_view> schemes;
};

constexpr std::string_view kS3Schemes[] = {"s3", "s3a", "s3n"};
constexpr std::string_view kGcsSchemes[] = {"gs", "gcs"};
constexpr std::string_view kAzureSchemes[] = {"abfs", "abfss", "az"};

constexpr StorageKind kStorages[] = {
  {.type = "s3", .provider = "iceberg", .schemes = kS3Schemes},
  {.type = "gcs", .provider = "iceberg", .schemes = kGcsSchemes},
  {.type = "azure", .provider = "config", .schemes = kAzureSchemes},
};

constexpr std::string_view kRenewal[] = {
  "refresh_info",
  "refresh",
  "expiration_epoch",
  "expiration_epoch_ms",
};
constexpr std::string_view kHttpValues[] = {
  "http_proxy",         "http_proxy_username", "http_proxy_password",
  "extra_http_headers", "verify_ssl",
};

const StorageKind& KindOf(Storage storage) noexcept {
  return kStorages[static_cast<size_t>(storage)];
}

std::string_view SchemeOf(std::string_view path) noexcept {
  return path.substr(0, path.find("://"));
}

bool Serves(std::string_view prefix, Storage storage) {
  return absl::c_any_of(KindOf(storage).schemes, [&](std::string_view scheme) {
    return absl::EqualsIgnoreCase(SchemeOf(prefix), scheme);
  });
}

Storage StorageOf(std::string_view location) {
  for (const auto storage : {Storage::Gcs, Storage::Azure}) {
    if (Serves(location, storage)) {
      return storage;
    }
  }
  return absl::StrContains(location, "storage.googleapis.com") ? Storage::Gcs
                                                               : Storage::S3;
}

const std::string* Find(const IcebergProperties& config,
                        std::string_view name) {
  const auto it = config.find(name);
  return it == config.end() || it->second.empty() ? nullptr : &it->second;
}

bool IsIn(std::string_view directory, std::string_view file) noexcept {
  return !directory.empty() && file.starts_with(directory) &&
         (directory.ends_with('/') ||
          file.substr(directory.size()).starts_with('/'));
}

std::array<std::string_view, 3> OwnPaths(
  const duckdb::IcebergTableMetadata& metadata) {
  return {metadata.GetLocation(), metadata.GetTableProperty("write.data.path"),
          metadata.GetTableProperty("write.metadata.path")};
}

std::vector<std::string> OwnScope(
  const duckdb::IcebergTableMetadata& metadata) {
  std::vector<std::string> scope;
  for (const auto path : OwnPaths(metadata)) {
    auto directory = absl::StrCat(path, path.ends_with('/') ? "" : "/");
    if (!path.empty() && absl::c_none_of(scope, [&](const auto& known) {
          return directory.starts_with(known);
        })) {
      scope.push_back(std::move(directory));
    }
  }
  return scope;
}

duckdb::Value KnownRegion(const duckdb::ClientContext& context) {
  const auto& region =
    duckdb::Settings::Find(context, duckdb::S3RegionSetting::SettingIndex)
      .value;
  if (region.IsNull() || duckdb::StringValue::Get(region).empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("No region was provided via the vended credentials"),
      ERR_HINT("Set the option default_region of the server, s3_region, or the "
               "environment variable AWS_REGION."));
  }
  return region;
}

void AddExpiration(const IcebergProperties& config, std::string_view name,
                   Values& values) {
  int64_t expires = 0;
  if (const auto* text = Find(config, name);
      text && absl::SimpleAtoi(*text, &expires)) {
    values.insert_or_assign(duckdb::Identifier{"expiration_epoch_ms"},
                            duckdb::Value::BIGINT(expires));
  }
}

void AddS3(const duckdb::ClientContext& context,
           const IcebergProperties& config, Values& values) {
  struct Renamed {
    std::string_view property;
    std::string_view name;
  };
  constexpr Renamed kNames[] = {
    {"region", "region"},
    {"client.region", "region"},
    {"s3.region", "region"},
    {"s3.access-key-id", "key_id"},
    {"s3.secret-access-key", "secret"},
    {"s3.session-token", "session_token"},
    {"s3.endpoint", "endpoint"},
  };
  for (const auto& [property, name] : kNames) {
    if (const auto* value = Find(config, property)) {
      values.insert_or_assign(duckdb::Identifier{name}, duckdb::Value{*value});
    }
  }
  AddExpiration(config, "s3.session-token-expires-at-ms", values);
  if (const auto* style = Find(config, "s3.path-style-access")) {
    bool by_path = false;
    if (!duckdb::TryCastStringBool(*style, by_path, false)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                      ERR_MSG("Unexpected value ('", *style,
                              "') for 's3.path-style-access' in 'config' "
                              "property"));
    }
    values.insert_or_assign(duckdb::Identifier{"use_ssl"},
                            duckdb::Value::BOOLEAN(!by_path));
    if (by_path) {
      values.insert_or_assign(duckdb::Identifier{"url_style"},
                              duckdb::Value{"path"});
    }
  }
  if (!config.empty() && !values.contains("region")) {
    values.emplace(duckdb::Identifier{"region"}, KnownRegion(context));
  }
}

void AddGcs(const IcebergProperties& config, Values& values) {
  if (const auto* token = Find(config, "gcs.oauth2.token")) {
    values.insert_or_assign(duckdb::Identifier{"bearer_token"},
                            duckdb::Value{*token});
    AddExpiration(config, "gcs.oauth2.token-expires-at", values);
  }
}

void AddAzure(const IcebergProperties& config, Values& values) {
  constexpr std::string_view kToken = "adls.sas-token.";
  for (const auto& [name, token] : config) {
    if (!name.starts_with(kToken) || token.empty()) {
      continue;
    }
    const auto host = std::string_view{name}.substr(kToken.size());
    const auto account = host.substr(0, host.find('.'));
    if (account.empty()) {
      continue;
    }
    const auto service = host.find('.', account.size() + 1);
    const auto suffix = service == std::string_view::npos
                          ? std::string_view{}
                          : host.substr(service + 1);
    values.insert_or_assign(duckdb::Identifier{"account_name"},
                            duckdb::Value{std::string{account}});
    values.insert_or_assign(
      duckdb::Identifier{"connection_string"},
      duckdb::Value{
        absl::StrCat("AccountName=", account, ";SharedAccessSignature=", token,
                     suffix.empty() ? "" : ";EndpointSuffix=", suffix)});
    return;
  }
}

void Add(const duckdb::ClientContext& context, Storage storage,
         const IcebergProperties& config, Values& values) {
  switch (storage) {
    case Storage::S3:
      return AddS3(context, config, values);
    case Storage::Gcs:
      return AddGcs(config, values);
    case Storage::Azure:
      return AddAzure(config, values);
  }
}

void Complete(const duckdb::KeyValueSecret& secret, Values& values) {
  for (const auto& [name, value] : secret.secret_map) {
    if (!value.IsNull() &&
        !absl::c_linear_search(kRenewal, std::string_view{name})) {
      values.emplace(name, value);
    }
  }
}

catalog::SecretValues::Ptr FindOwn(catalog::RemoteCall& call,
                                   std::string_view type,
                                   std::string_view path) {
  const auto secret =
    catalog::FindSecret(&call.session, call.secrets, type, path);
  return secret ? catalog::ValuesOf(&call.session, *secret) : nullptr;
}

Values DefaultsOf(const IcebergSettings& settings,
                  const duckdb::KeyValueSecret* signer) {
  Values values;
  if (signer) {
    Complete(*signer, values);
  }
  const auto& region =
    signer ? settings.signing_region : settings.default_region;
  if (!region.empty()) {
    values.emplace(duckdb::Identifier{"region"}, duckdb::Value{region});
  }
  return values;
}

void AddHttp(catalog::RemoteCall& call, const IcebergSettings& settings,
             const duckdb::KeyValueSecret* signer, Values& values) {
  const auto found = signer && !signer->TryGetValue("http_proxy").IsNull()
                       ? nullptr
                       : FindOwn(call, "http", settings.uri);
  const auto* http = found ? found.get() : signer;
  if (!http) {
    return;
  }
  for (const auto name : kHttpValues) {
    const duckdb::Identifier key{name};
    if (auto value = http->TryGetValue(key); !value.IsNull()) {
      values.insert_or_assign(key, std::move(value));
    }
  }
}

void CompleteUnnamed(catalog::RemoteCall& call, const IcebergSettings& settings,
                     Storage storage, std::string_view location,
                     Values& values) {
  if (const auto own = FindOwn(call, KindOf(storage).type, location)) {
    Complete(*own, values);
  }
  const auto host = WithoutScheme(settings.uri);
  const bool tables = host.starts_with("s3tables");
  if (tables || host.starts_with("glue")) {
    values.erase(duckdb::Identifier{"endpoint"});
  }
  if (tables) {
    values.insert_or_assign(duckdb::Identifier{"region"},
                            duckdb::Value{RegionOfTables(settings.warehouse)});
  }
}

}  // namespace

bool HoldsFile(const IcebergTable& table, std::string_view file) {
  const auto& credentials = table.credentials;
  return absl::c_any_of(
           OwnPaths(*table.metadata),
           [&](std::string_view path) { return IsIn(path, file); }) ||
         (credentials.size() > 1 &&
          absl::c_any_of(credentials, [&](const auto& credential) {
            return file.starts_with(credential.prefix);
          }));
}

std::vector<catalog::RemoteKeys> KeysOf(catalog::RemoteCall& call,
                                        const IcebergSettings& settings,
                                        const catalog::RemotePath& path,
                                        const IcebergTable& table) {
  const auto& location = table.metadata->GetLocation();
  const auto storage = StorageOf(location);
  const auto& kind = KindOf(storage);
  const auto signer = settings.login == IcebergLogin::SigV4
                        ? catalog::ValuesOf(&call.session, *SigningSecret(call))
                        : nullptr;
  auto shared = DefaultsOf(settings, signer.get());
  Add(call.session, storage, table.config, shared);
  std::vector<catalog::RemoteKeys> keys;
  const auto add = [&](std::vector<std::string> scope, Values values) {
    AddHttp(call, settings, signer.get(), values);
    auto secret = std::make_shared<duckdb::KeyValueSecret>(
      std::move(scope), duckdb::Identifier{kind.type},
      duckdb::Identifier{kind.provider},
      duckdb::Identifier{absl::StrJoin(path, ".")});
    secret->secret_map = std::move(values);
    secret->redact_keys = {"secret", "session_token", "bearer_token",
                           "connection_string", "http_proxy_password"};
    keys.push_back(std::move(secret));
  };
  const bool only = table.credentials.size() == 1;
  for (const auto& credential : table.credentials) {
    if (!only && !Serves(credential.prefix, storage)) {
      continue;
    }
    auto scope = [&] {
      if (only) {
        return OwnScope(*table.metadata);
      }
      std::vector<std::string> prefixes{
        absl::StrContains(credential.prefix, "://")
          ? credential.prefix
          : absl::StrCat(credential.prefix, "://")};
      if (!location.starts_with(prefixes.front())) {
        prefixes.push_back(location);
      }
      return prefixes;
    }();
    auto values = shared;
    Add(call.session, storage, credential.config, values);
    add(std::move(scope), std::move(values));
  }
  if (!keys.empty()) {
    return keys;
  }
  CompleteUnnamed(call, settings, storage, location, shared);
  if (!shared.empty()) {
    add(OwnScope(*table.metadata), std::move(shared));
  }
  return keys;
}

}  // namespace sdb::remote
