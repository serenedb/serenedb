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

#include "iresearch/httpfs/azure/config.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>

#include <cstdlib>
#include <iresearch/cloud/azure/credentials.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/httpfs/settings.hpp>
#include <iresearch/main/secret/secret_manager.hpp>
#include <iresearch/utils/hmac.hpp>

namespace irs::httpfs::azure {
namespace {

constexpr std::string_view kDevelopmentKey =
  "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
  "K1SZFPTOtr/KBHBeksoGMGw==";

constexpr const char* kPrefixes[] = {"azure://", "az://", "abfss://",
                                     "abfs://"};

[[noreturn]] void Malformed(std::string_view url) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("The URL ", url,
            " does not match the expected formats: (azure|az)://<container>/"
            "[<path>] or the fully qualified one: (abfs[s]|azure|az)://"
            "<storage account>.<endpoint>/<container>/[<path>] or "
            "abfs[s]://<container>@<storage account>.<endpoint>/[<path>]"));
}

std::string Setting(duckdb::optional_ptr<duckdb::FileOpener> opener,
                    const char* name) {
  duckdb::Value value;
  if (duckdb::FileOpener::TryGetCurrentSetting(opener, name, value) &&
      !value.IsNull()) {
    return value.ToString();
  }
  return {};
}

std::string Text(const duckdb::KeyValueSecret& secret, const char* key,
                 bool required = false) {
  auto value = secret.TryGetValue(duckdb::Identifier{key}, required);
  return value.IsNull() ? std::string{} : value.ToString();
}

bool Matches(std::string_view connection, std::string_view account) {
  const auto at = connection.find("AccountName=");
  if (at == std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("A invalid connection string has been provided."));
  }
  return connection.substr(at + 12, account.size()) == account;
}

void Proxy(http::Options& options, std::string_view proxy, std::string username,
           std::string password) {
  options.proxy = {.username = std::move(username),
                   .password = std::move(password)};
  if (!proxy.empty()) {
    http::ParseProxy(proxy, options.proxy);
  }
}

void Apply(const ConnectionString& connection, Service service,
           Config& config) {
  config.account = connection.account;
  config.base = service == Service::Blob ? connection.blob : connection.dfs;
  if (!connection.key.empty()) {
    config.auth = AuthKind::SharedKey;
    if (!absl::Base64Unescape(connection.key, &config.key)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("The AccountKey of the Azure connection string is not base64"));
    }
  } else if (!connection.sas.empty()) {
    config.auth = AuthKind::Sas;
    config.sas = connection.sas;
  }
}

std::string AccountUrl(std::string_view account, std::string_view endpoint) {
  return absl::StrCat("https://", account, ".", endpoint);
}

}  // namespace

Url Url::Parse(std::string_view url) {
  bool known = false;
  for (const auto* prefix : kPrefixes) {
    known = known || absl::StartsWith(url, prefix);
  }
  if (!known) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "URL needs to start with azure:// or az:// or abfss:// or abfs://"));
  }
  Url result;
  const auto begin = url.find("//") + 2;
  const auto dot = url.find('.', begin);
  const auto slash = url.find('/', begin);
  const auto at = url.find('@', begin);
  if (slash == std::string_view::npos) {
    Malformed(url);
  }
  if (dot != std::string_view::npos && dot < slash) {
    result.qualified = true;
    if (absl::StartsWith(url, "abfs") && at != std::string_view::npos) {
      const auto path = url.find('/', begin + 1);
      if (path == std::string_view::npos) {
        Malformed(url);
      }
      result.container = url.substr(begin, at - begin);
      result.account = url.substr(at + 1, dot - at - 1);
      result.endpoint = url.substr(dot + 1, path - dot - 1);
      result.path = url.substr(path + 1);
    } else {
      const auto container = url.find('/', dot);
      if (container == std::string_view::npos) {
        Malformed(url);
      }
      const auto path = url.find('/', container + 1);
      if (path == std::string_view::npos) {
        Malformed(url);
      }
      result.account = url.substr(begin, dot - begin);
      result.endpoint = url.substr(dot + 1, container - dot - 1);
      result.container = url.substr(container + 1, path - container - 1);
      result.path = url.substr(path + 1);
    }
  } else {
    result.container = url.substr(begin, slash - begin);
    if (result.container.empty()) {
      Malformed(url);
    }
    result.path = url.substr(slash + 1);
  }
  result.prefix = url.substr(0, begin);
  return result;
}

std::string Url::Root() const {
  if (qualified) {
    return absl::StrCat(prefix, account, ".", endpoint, "/", container, "/");
  }
  return absl::StrCat(prefix, container, "/");
}

bool Config::SameAuth(const Config& other) const noexcept {
  return base == other.base && auth == other.auth && key == other.key &&
         sas == other.sas && bearer == other.bearer && tokens == other.tokens;
}

ConnectionString ConnectionString::Parse(std::string_view text) {
  ConnectionString result;
  std::string protocol = "https";
  std::string suffix = "core.windows.net";
  bool development = false;
  for (const auto field : absl::StrSplit(text, ';', absl::SkipWhitespace{})) {
    const auto equals = field.find('=');
    if (equals == std::string_view::npos) {
      continue;
    }
    const auto name = absl::StripAsciiWhitespace(field.substr(0, equals));
    const auto value = absl::StripAsciiWhitespace(field.substr(equals + 1));
    if (absl::EqualsIgnoreCase(name, "AccountName")) {
      result.account = value;
    } else if (absl::EqualsIgnoreCase(name, "AccountKey")) {
      result.key = value;
    } else if (absl::EqualsIgnoreCase(name, "SharedAccessSignature")) {
      result.sas = absl::StripPrefix(value, "?");
    } else if (absl::EqualsIgnoreCase(name, "BlobEndpoint")) {
      result.blob = value;
    } else if (absl::EqualsIgnoreCase(name, "DfsEndpoint")) {
      result.dfs = value;
    } else if (absl::EqualsIgnoreCase(name, "DefaultEndpointsProtocol")) {
      protocol = value;
    } else if (absl::EqualsIgnoreCase(name, "EndpointSuffix")) {
      suffix = value;
    } else if (absl::EqualsIgnoreCase(name, "UseDevelopmentStorage")) {
      development = absl::EqualsIgnoreCase(value, "true");
    }
  }
  if (development) {
    if (result.account.empty()) {
      result.account = "devstoreaccount1";
      result.key = kDevelopmentKey;
    }
    if (result.blob.empty()) {
      result.blob = absl::StrCat("http://127.0.0.1:10000/", result.account);
    }
  }
  if (result.account.empty() && result.blob.empty() && result.dfs.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("A invalid connection string has been provided."));
  }
  if (result.dfs.empty()) {
    result.dfs =
      result.blob.empty()
        ? absl::StrCat(protocol, "://", result.account, ".dfs.", suffix)
        : absl::StrReplaceAll(result.blob, {{".blob.", ".dfs."}});
  }
  if (result.blob.empty()) {
    result.blob =
      absl::StrCat(protocol, "://", result.account, ".blob.", suffix);
  }
  for (auto* endpoint : {&result.blob, &result.dfs}) {
    while (!endpoint->empty() && endpoint->back() == '/') {
      endpoint->pop_back();
    }
  }
  return result;
}

Config Resolve(duckdb::optional_ptr<duckdb::FileOpener> opener,
               const std::string& path, const Url& url, Service service) {
  Config config;
  const std::string_view endpoint =
    service == Service::Blob ? "blob.core.windows.net" : "dfs.core.windows.net";
  duckdb::FileOpenerInfo info{path};
  config.options = http::ReadOptions(opener, &info);
  if (!httpfs::Setting(opener, "httpfs_connection_caching", true)) {
    config.options.keep_alive = false;
  }
  auto manager = duckdb::FileOpener::TryGetSecretManager(opener);
  auto transaction = duckdb::FileOpener::TryGetCatalogTransaction(opener);
  duckdb::SecretMatch match;
  if (manager && transaction) {
    match = manager->LookupSecret(*transaction, path, "azure");
  }
  if (match.HasMatch()) {
    const auto& secret = match.GetSecret().Cast<duckdb::KeyValueSecret>();
    auto proxy = Text(secret, "http_proxy");
    if (proxy.empty()) {
      if (const char* environment = std::getenv("HTTP_PROXY")) {
        proxy = environment;
      }
    }
    Proxy(config.options, proxy, Text(secret, "proxy_user_name"),
          Text(secret, "proxy_password"));
    const auto& provider = secret.GetProvider().GetIdentifierName();
    auto account_url = [&] {
      if (url.qualified) {
        config.account = url.account;
        return AccountUrl(url.account, url.endpoint);
      }
      config.account = Text(secret, "account_name", true);
      auto custom = Text(secret, "endpoint");
      return AccountUrl(config.account, custom.empty() ? endpoint : custom);
    };
    if (provider == "config") {
      const auto connection = Text(secret, "connection_string");
      if (!connection.empty()) {
        if (url.qualified && !Matches(connection, url.account)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("The provided connection string does not "
                                  "match the storage account named ",
                                  url.account));
        }
        Apply(ConnectionString::Parse(connection), service, config);
        return config;
      }
      config.base = account_url();
    } else if (provider == "credential_chain") {
      auto chain = Text(secret, "chain");
      config.tokens = irs::azure::Chain(chain.empty() ? "default" : chain,
                                        config.options.proxy);
      config.auth = AuthKind::Bearer;
      config.base = account_url();
    } else if (provider == "managed_identity") {
      irs::azure::Identity identity{Text(secret, "client_id"),
                                    Text(secret, "object_id"),
                                    Text(secret, "resource_id")};
      if (int{!identity.client_id.empty()} + int{!identity.object_id.empty()} +
            int{!identity.resource_id.empty()} >
          1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Only 1 of client_id, object_id, or resource_id, may be "
                  "specified with provider managed_identity"));
      }
      config.tokens = irs::azure::Managed(identity);
      config.auth = AuthKind::Bearer;
      config.base = account_url();
    } else if (provider == "service_principal") {
      const auto tenant = Text(secret, "tenant_id", true);
      const auto client = Text(secret, "client_id", true);
      const auto client_secret = Text(secret, "client_secret");
      const auto certificate = Text(secret, "client_certificate_path");
      if (!client_secret.empty()) {
        config.tokens = irs::azure::ClientSecret(tenant, client, client_secret,
                                                 config.options.proxy);
      } else if (!certificate.empty()) {
        config.tokens = irs::azure::ClientCertificate(
          tenant, client, certificate, config.options.proxy);
      } else {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Failed to fetch key 'client_secret' or "
                  "'client_certificate_path' from secret 'service_principal' "
                  "of type 'azure'"));
      }
      config.auth = AuthKind::Bearer;
      config.base = account_url();
    } else if (provider == "access_token") {
      config.bearer = Text(secret, "access_token", true);
      config.auth = AuthKind::Bearer;
      config.base = account_url();
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Unsupported provider type ", provider, " for azure"));
    }
    return config;
  }
  Proxy(config.options, Setting(opener, "azure_http_proxy"),
        Setting(opener, "azure_proxy_user_name"),
        Setting(opener, "azure_proxy_password"));
  if (service == Service::Dfs) {
    if (!url.qualified) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Cannot identify the storage account from path '", path,
                "'. To connect anonymously to a storage account easier a "
                "fully qualified path has to be provided or secret must be "
                "created."));
    }
    config.account = url.account;
    config.base = AccountUrl(url.account, url.endpoint);
    return config;
  }
  const auto connection = Setting(opener, "azure_storage_connection_string");
  if (!connection.empty() && Matches(connection, url.account)) {
    Apply(ConnectionString::Parse(connection), service, config);
    return config;
  }
  auto custom = url.endpoint;
  if (custom.empty()) {
    custom = Setting(opener, "azure_endpoint");
  }
  config.account =
    url.account.empty() ? Setting(opener, "azure_account_name") : url.account;
  if (config.account.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                    ERR_MSG("No valid Azure credentials found!"));
  }
  config.base = AccountUrl(config.account, custom.empty() ? endpoint : custom);
  if (const auto chain = Setting(opener, "azure_credential_chain");
      !chain.empty()) {
    config.tokens = irs::azure::Chain(chain, config.options.proxy);
    config.auth = AuthKind::Bearer;
  }
  return config;
}

std::string Sign(std::string_view key, std::string_view text) {
  const auto digest = HmacSha256(
    {reinterpret_cast<const uint8_t*>(key.data()), key.size()}, text);
  return absl::Base64Escape(
    {reinterpret_cast<const char*>(digest.data()), digest.size()});
}

}  // namespace irs::httpfs::azure
