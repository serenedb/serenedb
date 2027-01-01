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

#include "server/remote/files/azure/config.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/string/url.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/network/http/client_settings.hpp"
#include "server/remote/cloud/azure/credentials.hpp"
#include "server/remote/cloud/command.hpp"
#include "server/remote/files/settings.hpp"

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
    ERR_MSG(
      "The URL ", url,
      " does not match the expected formats: (azure|az)://<container>/[<path>] "
      "or the fully qualified one: (abfs[s]|azure|az)://<storage "
      "account>.<endpoint>/<container>/[<path>] or "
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

std::string Text(const duckdb::KeyValueSecret& secret, const char* key) {
  const auto value = secret.TryGetValue(key);
  return value.IsNull() ? std::string{} : value.ToString();
}

std::string Required(const duckdb::KeyValueSecret& secret, const char* key) {
  auto value = Text(secret, key);
  if (value.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("secret \"", secret.GetName(), "\" has no ", key));
  }
  return value;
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

std::string_view DefaultEndpoint(Service service) {
  return service == Service::Blob ? "blob.core.windows.net"
                                  : "dfs.core.windows.net";
}

std::shared_ptr<cloud::TokenSource> MakeTokens(
  const duckdb::KeyValueSecret& secret, const http::Proxy& proxy) {
  const std::string_view provider = secret.GetProvider();
  if (provider == "credential_chain") {
    const auto chain = Text(secret, "chain");
    return irs::azure::Chain(chain.empty() ? "default" : chain, proxy);
  }
  if (provider == "managed_identity") {
    const irs::azure::Identity identity{
      .client_id = Text(secret, "client_id"),
      .object_id = Text(secret, "object_id"),
      .resource_id = Text(secret, "resource_id"),
    };
    if (int{!identity.client_id.empty()} + int{!identity.object_id.empty()} +
          int{!identity.resource_id.empty()} >
        1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Only 1 of client_id, object_id, or resource_id, may be "
                "specified with provider managed_identity"));
    }
    return irs::azure::Managed(identity);
  }
  const auto tenant = Required(secret, "tenant_id");
  const auto client = Required(secret, "client_id");
  if (const auto certificate = Text(secret, "client_certificate_path");
      !certificate.empty() && Text(secret, "client_secret").empty()) {
    return irs::azure::ClientCertificate(tenant, client, certificate, proxy);
  }
  return irs::azure::ClientSecret(tenant, client,
                                  Required(secret, "client_secret"), proxy);
}

//! A chain that no secret names uses the identity of the server itself, so
//! all statements share its tokens as long as the server runs
std::shared_ptr<cloud::TokenSource> ServerTokens(std::string_view chain,
                                                 const http::Proxy& proxy) {
  struct Shared {
    Shared(std::string_view chain, const http::Proxy& proxy)
      : tokens{irs::azure::Chain(chain, proxy)} {}

    std::shared_ptr<cloud::TokenSource> tokens;
  };

  return duckdb::GlobalObjectCache::Get()
    .GetOrCreate<Shared>(
      Runtime::Get().Objects(),
      absl::StrCat(chain, "\n", proxy.host, "\n", proxy.port, "\n",
                   proxy.username, "\n", proxy.password),
      chain, proxy)
    ->tokens;
}

void Apply(const duckdb::KeyValueSecret& secret, const Url& url,
           Service service, Config& config) {
  auto proxy = Text(secret, "http_proxy");
  if (proxy.empty()) {
    proxy = cloud::Env("HTTP_PROXY");
  }
  Proxy(config.options, proxy, Text(secret, "proxy_user_name"),
        Text(secret, "proxy_password"));
  const std::string_view provider = secret.GetProvider();
  if (provider == "config") {
    if (const auto text = Text(secret, "connection_string"); !text.empty()) {
      const auto connection = ConnectionString::Parse(text);
      if (url.qualified && connection.account != url.account) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("The provided connection string does not match the storage "
                  "account named ",
                  url.account));
      }
      Apply(connection, service, config);
      return;
    }
  } else {
    config.auth = AuthKind::Bearer;
  }
  if (provider == "credential_chain" || provider == "managed_identity" ||
      provider == "service_principal") {
    config.tokens = secret.Tokens(config.options.proxy, [&] {
      return MakeTokens(secret, config.options.proxy);
    });
  } else if (provider == "access_token") {
    config.bearer = Required(secret, "access_token");
  }
  if (url.qualified) {
    config.account = url.account;
    config.base = AccountUrl(url.account, url.endpoint);
    return;
  }
  config.account = Required(secret, "account_name");
  const auto endpoint = Text(secret, "endpoint");
  config.base = AccountUrl(
    config.account, endpoint.empty() ? DefaultEndpoint(service) : endpoint);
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
    endpoint->resize(url::WithoutSlashes(*endpoint).size());
  }
  return result;
}

Config Resolve(duckdb::optional_ptr<duckdb::FileOpener> opener,
               const std::string& path, const Url& url, Service service) {
  Config config;
  config.options = http::ReadOptions(opener);
  if (!httpfs::Setting<duckdb::HttpfsConnectionCachingSetting>(opener)) {
    config.options.keep_alive = false;
  }
  if (opener) {
    const duckdb::KeyValueSecretReader reader{*opener, path, "azure"};
    if (const auto* secret = reader.Secret()) {
      Apply(*secret, url, service, config);
      return config;
    }
  }
  Proxy(config.options, Setting(opener, "azure_http_proxy"),
        Setting(opener, "azure_proxy_user_name"),
        Setting(opener, "azure_proxy_password"));
  if (service == Service::Dfs) {
    if (!url.qualified) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Cannot identify the storage account from path '", path,
                "'. To connect anonymously to a storage account easier a fully "
                "qualified path has to be provided or secret must be "
                "created."));
    }
    config.account = url.account;
    config.base = AccountUrl(url.account, url.endpoint);
    return config;
  }
  if (const auto text = Setting(opener, "azure_storage_connection_string");
      !text.empty()) {
    const auto connection = ConnectionString::Parse(text);
    if (url.account.empty() || connection.account == url.account) {
      Apply(connection, service, config);
      return config;
    }
  }
  auto custom = url.endpoint;
  if (custom.empty()) {
    custom = Setting(opener, "azure_endpoint");
  }
  config.account =
    url.account.empty() ? Setting(opener, "azure_account_name") : url.account;
  if (config.account.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("No valid Azure credentials found!"));
  }
  config.base = AccountUrl(config.account,
                           custom.empty() ? DefaultEndpoint(service) : custom);
  if (const auto chain = Setting(opener, "azure_credential_chain");
      !chain.empty()) {
    config.tokens = ServerTokens(chain, config.options.proxy);
    config.auth = AuthKind::Bearer;
  }
  return config;
}

std::string Sign(std::string_view key, std::string_view text) {
  return absl::Base64Escape(AsChars(HmacSha256(AsBytes(key), text)));
}

}  // namespace irs::httpfs::azure
