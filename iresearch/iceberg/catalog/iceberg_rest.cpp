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

#include "iresearch/iceberg/catalog/iceberg_rest.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>

#include <algorithm>
#include <array>
#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/gcp/credentials.hpp>
#include <iresearch/common/enums/http_status_code.hpp>
#include <iresearch/common/stack_depth.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/iceberg/iceberg_logging.hpp>
#include <iresearch/iceberg/rest_catalog/objects/catalog_config.hpp>
#include <iresearch/iceberg/rest_catalog/objects/get_namespace_response.hpp>
#include <iresearch/iceberg/rest_catalog/objects/iceberg_error_response.hpp>
#include <iresearch/iceberg/rest_catalog/objects/list_namespaces_response.hpp>
#include <iresearch/iceberg/rest_catalog/objects/list_tables_response.hpp>
#include <iresearch/iceberg/rest_catalog/objects/oauth_error.hpp>
#include <iresearch/iceberg/rest_catalog/objects/oauth_token_response.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "catalog/secret.h"

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

using catalog::RemoteCall;
using catalog::RemotePath;
using irs::http::Method;

constexpr std::string_view kNotIceberg = "NoSuchIcebergTableException";
constexpr int32_t kTokenLasts = 3600;

struct Endpoint {
  std::string_view text;
  IcebergCan can;
};

constexpr Endpoint kEndpoints[] = {
  {"HEAD /v1/{prefix}/namespaces/{namespace}", IcebergCan::FindSchema},
  {"GET /v1/{prefix}/namespaces/{namespace}", IcebergCan::GetSchema},
  {
    "POST /v1/{prefix}/namespaces/{namespace}/properties",
    IcebergCan::ChangeSchema,
  },
  {"GET /v1/{prefix}/namespaces/{namespace}/views", IcebergCan::ListViews},
  {"GET /v1/{prefix}/namespaces/{namespace}/views/{view}", IcebergCan::GetView},
  {"POST /v1/{prefix}/namespaces/{namespace}/views", IcebergCan::CreateView},
  {"POST /v1/{prefix}/transactions/commit", IcebergCan::CommitMany},
  {
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
    IcebergCan::GetKeys,
  },
  {
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
    IcebergCan::PlanScan,
  },
};

constexpr uint32_t MaskOf(IcebergCan can) noexcept {
  return uint32_t{1} << static_cast<uint32_t>(can);
}

constexpr uint32_t AssumedOf(IcebergEndpoint endpoint) noexcept {
  switch (endpoint) {
    case IcebergEndpoint::Rest:
      return MaskOf(IcebergCan::GetSchema) | MaskOf(IcebergCan::ChangeSchema) |
             MaskOf(IcebergCan::CommitMany);
    case IcebergEndpoint::Glue:
      return MaskOf(IcebergCan::GetSchema);
    case IcebergEndpoint::S3Tables:
      return MaskOf(IcebergCan::GetSchema) | MaskOf(IcebergCan::FindSchema);
  }
}

void AppendParameter(std::string& query, std::string_view name,
                     std::string_view value) {
  absl::StrAppend(&query, query.empty() ? "" : "&", name, "=");
  irs::aws::AppendUriEncoded(query, value, true);
}

std::string DescribeStatus(uint16_t status) {
  return absl::StrCat(
    "HTTP ", status, " (",
    duckdb::HTTPStatusMessage(duckdb::ToHTTPStatusCode(status)), ")");
}

int SqlStateOf(uint16_t status) noexcept {
  switch (status) {
    case 401:
      return ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION;
    case 403:
      return ERRCODE_INSUFFICIENT_PRIVILEGE;
    case 404:
      return ERRCODE_UNDEFINED_OBJECT;
    case 409:
      return ERRCODE_T_R_SERIALIZATION_FAILURE;
    default:
      return ERRCODE_FDW_ERROR;
  }
}

std::optional<api::ErrorModel> ErrorOf(const irs::http::Response& response) {
  duckdb::JSONParseError ignored;
  const auto document = duckdb::JSONDocument::TryParse(
    response.body.data(), response.body.size(), ignored);
  if (!document) {
    return std::nullopt;
  }
  const auto root = document->GetRoot();
  const auto error = root.GetMember("error");
  if (!error.IsValid() || !error.GetMember("message").IsValid() ||
      !error.GetMember("type").IsValid() ||
      !error.GetMember("code").IsValid()) {
    return std::nullopt;
  }
  return std::move(api::IcebergErrorResponse::FromJSON(root)._error);
}

std::string ReasonOf(const irs::http::Response& response) {
  if (auto error = ErrorOf(response)) {
    return std::move(error->message);
  }
  return response.body;
}

struct Signer {
  std::string_view service;
  std::string_view region;
};

Signer SignerOf(const IcebergSettings& settings, std::string_view host) {
  Signer signer{settings.signing_service, settings.signing_region};
  if (!signer.service.empty() && !signer.region.empty()) {
    return signer;
  }
  std::string_view previous;
  for (const std::string_view part : absl::StrSplit(host, '.')) {
    if (absl::c_count(part, '-') >= 2 && absl::ascii_isdigit(part.back()) &&
        !previous.empty()) {
      if (signer.service.empty()) {
        signer.service = previous;
      }
      if (signer.region.empty()) {
        signer.region = part;
      }
      return signer;
    }
    previous = part;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
    ERR_MSG("cannot tell the AWS service and region of \"", host, "\""),
    ERR_HINT("Set the options \"sigv4_service\" and \"sigv4_region\"."));
}

irs::aws::Credentials SigningKeysOf(const duckdb::KeyValueSecret& secret) {
  const auto text = [&](const char* name) {
    const auto value = secret.TryGetValue(name);
    return value.IsNull() ? std::string{} : value.ToString();
  };
  return {
    .access_key_id = text("key_id"),
    .secret_access_key = text("secret"),
    .session_token = text("session_token"),
  };
}

void LogBody(duckdb::ClientContext& context, std::string_view url,
             std::string_view body) {
  if (!duckdb::Logger::Get(context).ShouldLog(duckdb::IcebergLogType::NAME,
                                              duckdb::IcebergLogType::LEVEL)) {
    return;
  }
  const auto limit =
    duckdb::Settings::Get<duckdb::IcebergLoggingPostBodyTruncateLimitSetting>(
      context);
  DUCKDB_LOG(context, duckdb::IcebergLogType, "%s",
             absl::StrCat("POST ", url, " body=",
                          limit == 0 ? "<body omitted>" : body.substr(0, limit),
                          limit != 0 && body.size() > limit ? "... (truncated)"
                                                            : ""));
}

class OAuthTokens final : public irs::cloud::TokenSource {
 public:
  OAuthTokens(IcebergCredentials credentials, irs::http::Options options)
    : _credentials{std::move(credentials)}, _options{std::move(options)} {}

 protected:
  std::optional<irs::cloud::Token> Fetch() final {
    if (!_credentials.token.empty()) {
      _lasts = _credentials.expires_in;
      return Lasting(std::exchange(_credentials.token, {}));
    }
    if (!_credentials.CanLogIn()) {
      return std::nullopt;
    }
    auto token = [&] {
      if (!_credentials.refresh_token.empty()) {
        try {
          return FetchIcebergToken(_credentials, _options);
        } catch (const std::exception&) {
          _credentials.refresh_token.clear();
        }
      }
      return FetchIcebergToken(_credentials, _options);
    }();
    if (!token.refresh_token.empty()) {
      _credentials.refresh_token = std::move(token.refresh_token);
    }
    if (token.expires_in > 0) {
      _lasts = token.expires_in;
    } else if (_lasts == 0) {
      _lasts = kTokenLasts;
    }
    return Lasting(std::move(token.value));
  }

 private:
  irs::cloud::Token Lasting(std::string value) const {
    irs::cloud::Token token{.value = std::move(value)};
    if (_lasts > 0) {
      token.expiration = irs::cloud::UnixNow() + _lasts -
                         std::min(30, _lasts / 2) + irs::cloud::kRefreshBefore;
    }
    return token;
  }

  IcebergCredentials _credentials;
  const irs::http::Options _options;
  int32_t _lasts = 0;
};

}  // namespace

irs::http::Options HttpOptionsOf(duckdb::ClientContext& context) {
  duckdb::ClientContextFileOpener opener{context};
  return irs::http::ReadOptions(&opener);
}

void CheckIcebergLogin(duckdb::ClientContext& context,
                       const IcebergCredentials& credentials) {
  const bool has_client =
    !credentials.client_id.empty() && !credentials.client_secret.empty();
  if (!credentials.token.empty()) {
    if (!credentials.refresh_token.empty() && !has_client) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                      ERR_MSG("Refresh-token credentials require both "
                              "'client_id' and 'client_secret'"));
    }
    return;
  }
  if (credentials.server_uri.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("AUTHORIZATION_TYPE is 'oauth2', yet no 'oauth2_server_uri' was "
              "provided, and no 'uri' was provided to fall back on. Please "
              "provide one or change the 'authorization_type'."));
  }
  if (!has_client) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("Missing required parameter '",
              credentials.client_id.empty() ? "client_id" : "client_secret",
              "' for authorization_type 'oauth2'"));
  }
  if (credentials.guessed_server_uri) {
    DUCKDB_LOG(context, duckdb::IcebergLogType,
               "'oauth2_server_uri' is not set, defaulting to deprecated "
               "'{uri}/v1/oauth/tokens' oauth2_server_uri");
  }
}

IcebergToken FetchIcebergToken(const IcebergCredentials& credentials,
                               const irs::http::Options& options) {
  std::vector<irs::http::Header> headers;
  headers.reserve(credentials.headers.size() + 1);
  for (const auto& [name, value] : credentials.headers) {
    headers.push_back({name, value});
  }
  std::string body;
  std::string basic;
  if (credentials.refresh_token.empty()) {
    AppendParameter(body, "grant_type", "client_credentials");
    AppendParameter(body, "scope",
                    credentials.scope.empty() ? "PRINCIPAL_ROLE:ALL"
                                              : credentials.scope);
    basic = absl::StrCat("Basic ",
                         absl::Base64Escape(absl::StrCat(
                           credentials.client_id, ":",
                           credentials.client_secret)));
    headers.push_back({"Authorization", basic});
  } else {
    AppendParameter(body, "grant_type", "refresh_token");
    AppendParameter(body, "refresh_token", credentials.refresh_token);
    AppendParameter(body, "client_id", credentials.client_id);
    AppendParameter(body, "client_secret", credentials.client_secret);
    if (!credentials.scope.empty()) {
      AppendParameter(body, "scope", credentials.scope);
    }
  }
  const auto uri = WithScheme(credentials.server_uri, "http://");
  const auto response = irs::cloud::Post(
    options, uri, "application/x-www-form-urlencoded", body, headers);
  const auto refuse = [&](std::string_view reason) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
      ERR_MSG("Could not get token from ", uri, ": ", reason));
  };
  if (response.status == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
      ERR_MSG("Could not get token from ", uri, ": ", response.error));
  }
  duckdb::JSONParseError ignored;
  const auto document = duckdb::JSONDocument::TryParse(
    response.body.data(), response.body.size(), ignored);
  if (response.status < 200 || response.status >= 300) {
    api::OAuthError error;
    if (document && error.TryFromJSON(document->GetRoot()).empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
        ERR_MSG("OAuth2 token request failed: ", error._error,
                error.error_description ? " - " : "",
                error.error_description.value_or("")),
        ERR_DETAIL(uri, " answered with ", DescribeStatus(response.status),
                   error.error_uri ? ", see " : "",
                   error.error_uri.value_or("")));
    }
    refuse(absl::StrCat(DescribeStatus(response.status), " - ",
                        std::string_view{response.body}.substr(0, 500)));
  }
  if (!document) {
    refuse("the answer is not valid JSON");
  }
  auto token = api::OAuthTokenResponse::FromJSON(document->GetRoot());
  if (!absl::EqualsIgnoreCase(token.token_type, "bearer")) {
    refuse(absl::StrCat("tokens of type \"", token.token_type,
                        "\" are not supported, only \"bearer\""));
  }
  return {
    .value = std::move(token.access_token),
    .refresh_token = std::move(token.refresh_token).value_or(""),
    .expires_in = token.expires_in.value_or(0),
  };
}

std::shared_ptr<irs::cloud::TokenSource> GoogleTokens(
  const IcebergCredentials& credentials, const irs::http::Options& options) {
  const auto scope =
    credentials.scope.empty()
      ? std::string{irs::gcp::kScope}
      : absl::StrReplaceAll(credentials.scope, {{",", " "}});
  const bool has_email = !credentials.client_email.empty();
  if (has_email != !credentials.private_key.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("Google service-account credentials require both 'client_email' "
              "and 'private_key'. Provide both (from the service-account key "
              "file), or neither to use the application default credentials"));
  }
  if (has_email) {
    return irs::gcp::FromKey(
      {
        .email = credentials.client_email,
        .private_key = credentials.private_key,
        .private_key_id = credentials.private_key_id,
        .token_uri = credentials.token_uri,
      },
      scope, options);
  }
  if (!credentials.token_uri.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("'token_uri' belongs to a service account key: give "
              "'client_email' and 'private_key' too, or leave all three out "
              "to use the application default credentials"));
  }
  return irs::gcp::Default(scope, options.proxy);
}

void ThrowNoGoogleLogin() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
    ERR_MSG("No Google credentials found: give the secret 'client_email' and "
            "'private_key' from a service account key, set "
            "GOOGLE_APPLICATION_CREDENTIALS, run 'gcloud auth "
            "application-default login', or run on Google Cloud"));
}

void Pause(duckdb::ClientContext& context, absl::Duration duration) {
  context.InterruptCheck();
  {
    const duckdb::TaskScheduler::BlockingScope blocking;
    std::ignore = context.GetSchedulerAccount()->interrupts.Sleep(duration);
  }
  context.InterruptCheck();
}

void IcebergRest::Connect(RemoteCall& call) {
  _connected.Call([&] {
    const auto& credentials = _settings.credentials;
    if (!_settings.uri_secret.empty()) {
      DUCKDB_LOG(call.session, duckdb::IcebergLogType,
                 "'uri' is inferred from the ICEBERG secret '%s'",
                 _settings.uri_secret);
    }
    if (_settings.login == IcebergLogin::OAuth2) {
      CheckIcebergLogin(call.session, credentials);
      _tokens = std::make_shared<OAuthTokens>(
        credentials, irs::cloud::TokenOptions(HttpOptionsOf(call.session)));
    } else if (_settings.login == IcebergLogin::Google) {
      _tokens = GoogleTokens(credentials, HttpOptionsOf(call.session));
    }
    _base = absl::StrCat(_settings.uri, "/v1");
    IcebergRequest request{.path = "/config"};
    if (!_settings.warehouse.empty() && _settings.warehouse != ":") {
      AppendParameter(request.query, "warehouse", _settings.warehouse);
    }
    const auto response = Send(call, request);
    if (response.status != 200) {
      ThrowRefused(call, request, response);
    }
    const auto config = api::CatalogConfig::FromJSON(
      Parse(call, request, response)->GetRoot());
    const auto property = [&](const char* name) -> const std::string* {
      for (const auto* values : {&config.overrides, &config.defaults}) {
        if (const auto it = values->find(name); it != values->end()) {
          return &it->second;
        }
      }
      return nullptr;
    };
    if (const auto it = config.overrides.find("uri");
        it != config.overrides.end()) {
      _base = absl::StrCat(WithScheme(WithoutSlashes(it->second), "http://"),
                           "/v1");
    }
    if (const auto* prefix = property("prefix")) {
      const auto decoded = duckdb::StringUtil::URLDecode(*prefix);
      const auto append = [&](std::string_view part) {
        _base += '/';
        irs::aws::AppendUriEncoded(_base, part, true);
      };
      if (_settings.encode_entire_prefix || decoded != *prefix) {
        append(decoded);
      } else {
        for (const std::string_view part :
             absl::StrSplit(decoded, '/', absl::SkipEmpty{})) {
          append(part);
        }
      }
    }
    if (const auto* separator = property("namespace-separator")) {
      _separator = duckdb::StringUtil::URLDecode(*separator);
    }
    _can = AssumedOf(_settings.endpoint);
    if (config.endpoints) {
      _can = 0;
      for (const auto& endpoint : kEndpoints) {
        if (absl::c_linear_search(*config.endpoints, endpoint.text)) {
          _can |= MaskOf(endpoint.can);
        }
      }
    }
  });
}

std::string IcebergRest::SchemaPath(std::string_view schema) const {
  std::string path = "/namespaces/";
  irs::aws::AppendUriEncoded(
    path, absl::StrReplaceAll(schema, {{".", _separator}}), true);
  return path;
}

std::string IcebergRest::PathOf(const RemotePath& object,
                                std::string_view kind) const {
  auto path = absl::StrCat(SchemaPath(object.front()), "/", kind, "/");
  irs::aws::AppendUriEncoded(path, object.back(), true);
  return path;
}

std::string IcebergRest::UrlOf(const IcebergRequest& request) const {
  return absl::StrCat(_base, request.path, request.query.empty() ? "" : "?",
                      request.query);
}

irs::http::Response IcebergRest::Attempt(RemoteCall& call,
                                         const irs::http::Options& options,
                                         std::string_view url,
                                         const IcebergRequest& request,
                                         const irs::cloud::Token* token) {
  std::vector<irs::http::Header> headers;
  headers.reserve(_settings.credentials.headers.size() + 7);
  if (!request.body.empty()) {
    headers.push_back({"Content-Type", "application/json"});
  }
  if (request.delegates && _settings.vended_credentials) {
    headers.push_back({"X-Iceberg-Access-Delegation", "vended-credentials"});
  }
  const std::span<const char> whole{request.body};
  const std::span<const std::span<const char>> body{
    &whole, request.body.empty() ? size_t{0} : size_t{1}};
  std::string authorization;
  irs::aws::Credentials keys;
  irs::aws::Signature signature;
  std::array<char, 2 * irs::Sha256::kDigestSize> hash;
  if (_settings.login == IcebergLogin::SigV4) {
    keys = SigningKeysOf(
      *catalog::ValuesOf(&call.session, *SigningSecret(call)));
    const auto rest = WithoutScheme(url);
    const auto host = rest.substr(0, rest.find('/'));
    const auto signer = SignerOf(_settings, host);
    hash = irs::aws::PayloadHash(body);
    const std::string_view payload_hash{hash.data(), hash.size()};
    std::string path;
    irs::aws::AppendUriEncoded(
      path, rest.substr(host.size(), rest.find('?') - host.size()), false);
    signature = irs::aws::Sign(keys,
                               {
                                 .method = irs::http::MethodName(request.method),
                                 .host = host,
                                 .path = path,
                                 .query = request.query,
                                 .headers = headers,
                                 .payload_hash = payload_hash,
                                 .region = signer.region,
                                 .service = signer.service,
                               },
                               absl::Now(), &_signing_keys);
    headers.push_back({"x-amz-date", signature.Datetime()});
    headers.push_back({"x-amz-content-sha256", payload_hash});
    if (!keys.session_token.empty()) {
      headers.push_back({"x-amz-security-token", keys.session_token});
    }
    headers.push_back({"Authorization", signature.authorization});
  } else if (token) {
    authorization = absl::StrCat("Bearer ", token->value);
    headers.push_back({"Authorization", authorization});
  }
  if (!request.idempotency_key.empty()) {
    headers.push_back({"Idempotency-Key", request.idempotency_key});
  }
  for (const auto& [name, value] : _settings.credentials.headers) {
    headers.push_back({name, value});
  }
  return irs::http::Fetch(
    {
      .method = request.method,
      .url = url,
      .headers = headers,
      .body = body,
      .once = request.once,
    },
    options);
}

irs::http::Response IcebergRest::Send(RemoteCall& call,
                                      const IcebergRequest& request) {
  const auto url = UrlOf(request);
  if (request.method == Method::Post) {
    LogBody(call.session, url, request.body);
  }
  const auto options = HttpOptionsOf(call.session);
  auto token = _tokens ? _tokens->Current() : nullptr;
  if (token &&
      duckdb::Settings::Get<duckdb::IcebergTestForceTokenExpirySetting>(
        call.session)) {
    token = _tokens->Refresh(token.get());
  }
  if (_settings.login == IcebergLogin::Google && !token) {
    ThrowNoGoogleLogin();
  }
  auto response = Attempt(call, options, url, request, token.get());
  if (response.status == 401 && token) {
    const auto fresh = _tokens->Refresh(token.get());
    if (fresh && fresh->value != token->value) {
      response = Attempt(call, options, url, request, fresh.get());
    }
  }
  if (response.status == 0) {
    if (response.unsent) {
      catalog::ThrowCannotConnect(call.server, response.error);
    }
    if (!request.once) {
      catalog::ThrowConnectionLost(call.server, response.error);
    }
  }
  return response;
}

std::unique_ptr<duckdb::JSONDocument> IcebergRest::Parse(
  const RemoteCall& call, const IcebergRequest& request,
  const irs::http::Response& response) const {
  duckdb::JSONParseError error;
  auto document = duckdb::JSONDocument::TryParse(
    response.body.data(), response.body.size(), error);
  if (!document) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_ERROR),
      ERR_MSG("server \"", call.server.header.name,
              "\" sent an answer that is not valid JSON"),
      ERR_DETAIL("The request was ", irs::http::MethodName(request.method), " ",
                 UrlOf(request), "."));
  }
  if (document->GetRoot().GetMember("error").IsValid()) {
    ThrowRefused(call, request, response);
  }
  return document;
}

void IcebergRest::ThrowRefused(const RemoteCall& call,
                               const IcebergRequest& request,
                               const irs::http::Response& response) const {
  THROW_SQL_ERROR(
    ERR_CODE(SqlStateOf(response.status)),
    ERR_MSG("server \"", call.server.header.name, "\" answered with ",
            DescribeStatus(response.status), ": ", ReasonOf(response)),
    ERR_DETAIL("The request was ", irs::http::MethodName(request.method), " ",
               UrlOf(request), "."));
}

template<typename Page, typename Use>
bool IcebergRest::ForEachPage(RemoteCall& call, IcebergRequest request,
                              Use&& use) {
  const auto fixed = std::move(request.query);
  std::string token;
  do {
    request.query.clear();
    if (!token.empty()) {
      AppendParameter(request.query, "pageToken", token);
    }
    absl::StrAppend(&request.query,
                    request.query.empty() || fixed.empty() ? "" : "&", fixed);
    const auto response = Send(call, request);
    if (std::is_same_v<Page, api::ListTablesResponse> &&
        response.status == 404) {
      return true;
    }
    if (response.status == 401 || response.status == 403 ||
        response.status == 404) {
      call.session.WarnUser(absl::StrCat("GET ", UrlOf(request), " returned ",
                                         DescribeStatus(response.status)));
      return false;
    }
    if (!response.Success()) {
      ThrowRefused(call, request, response);
    }
    auto page =
      Page::FromJSON(Parse(call, request, response)->GetRoot());
    token = page.next_page_token ? std::move(page.next_page_token->value)
                                 : std::string{};
    use(std::move(page));
  } while (!token.empty());
  return true;
}

bool IcebergRest::Schemas(RemoteCall& call, std::string_view parent,
                          absl::FunctionRef<void(std::string)> found) {
  duckdb::StackDepth::Check();
  IcebergRequest request{.path = "/namespaces"};
  if (!parent.empty()) {
    AppendParameter(request.query, "parent",
                    absl::StrReplaceAll(parent, {{".", _separator}}));
  }
  std::vector<std::string> names;
  bool complete = ForEachPage<api::ListNamespacesResponse>(
    call, std::move(request), [&](api::ListNamespacesResponse page) {
      if (page.namespaces) {
        for (const auto& name : *page.namespaces) {
          names.push_back(absl::StrJoin(name.value, "."));
        }
      }
    });
  for (auto& name : names) {
    if (_settings.nested_namespaces) {
      complete &= Schemas(call, name, found);
    }
    found(std::move(name));
  }
  return complete;
}

bool IcebergRest::Names(RemoteCall& call, std::string_view schema,
                        std::string_view kind,
                        absl::FunctionRef<void(std::string)> found) {
  return ForEachPage<api::ListTablesResponse>(
    call,
    {
      .path = absl::StrCat(SchemaPath(schema), "/", kind),
      .delegates = kind == "tables",
    },
    [&](api::ListTablesResponse page) {
      if (page.identifiers) {
        for (auto& identifier : *page.identifiers) {
          found(std::move(identifier.name));
        }
      }
    });
}

bool IcebergRest::HasSchema(RemoteCall& call, std::string_view schema) {
  IcebergRequest request{.path = SchemaPath(schema)};
  const auto ask = [&](Method method) {
    request.method = method;
    return Send(call, request);
  };
  auto response = Can(IcebergCan::FindSchema) ? ask(Method::Head)
                                              : irs::http::Response{};
  const auto answers = [&] {
    return response.Success() || response.status == 403 ||
           response.status == 404;
  };
  if (!answers()) {
    response = ask(Method::Get);
    if (!answers()) {
      ThrowRefused(call, request, response);
    }
  }
  return response.Success();
}

irs::containers::NodeHashMap<std::string, std::string>
IcebergRest::PropertiesOf(RemoteCall& call, std::string_view schema) {
  if (!Can(IcebergCan::GetSchema)) {
    catalog::ThrowRemoteCannot(call.server, "read properties of schemas");
  }
  const IcebergRequest request{
    .path = SchemaPath(schema),
    .delegates = true,
  };
  const auto response = Send(call, request);
  if (response.status != 200) {
    ThrowRefused(call, request, response);
  }
  return api::GetNamespaceResponse::FromJSON(
           Parse(call, request, response)->GetRoot())
    .properties.value_or(
      irs::containers::NodeHashMap<std::string, std::string>{});
}

template<typename T>
std::optional<T> IcebergRest::Load(RemoteCall& call,
                                   const IcebergRequest& request) {
  const auto response = Send(call, request);
  if (response.status == 404) {
    const auto error = ErrorOf(response);
    if (!error || error->type != kNotIceberg) {
      return std::nullopt;
    }
  }
  if (response.status != 200) {
    ThrowRefused(call, request, response);
  }
  return T::FromJSON(Parse(call, request, response)->GetRoot());
}

bool IcebergRest::MaySendName(RemoteCall& call, const RemotePath& object,
                              std::string_view kind) {
  if (object.back().find_first_of("/\\") == std::string::npos) {
    return true;
  }
  bool listed = false;
  const bool complete =
    Names(call, object.front(), kind,
          [&](std::string name) { listed |= name == object.back(); });
  return listed || !complete;
}

std::optional<api::LoadTableResult> IcebergRest::Table(
  RemoteCall& call, const RemotePath& table) {
  if (!MaySendName(call, table, "tables")) {
    return std::nullopt;
  }
  return Load<api::LoadTableResult>(
    call, {.path = PathOf(table, "tables"), .delegates = true});
}

std::optional<api::LoadViewResult> IcebergRest::View(RemoteCall& call,
                                                     const RemotePath& view) {
  if (!Can(IcebergCan::GetView) || (Can(IcebergCan::ListViews) &&
                                    !MaySendName(call, view, "views"))) {
    return std::nullopt;
  }
  return Load<api::LoadViewResult>(call, {.path = PathOf(view, "views")});
}

std::vector<api::StorageCredential> IcebergRest::Keys(
  RemoteCall& call, const RemotePath& table, std::string_view plan) {
  IcebergRequest request{
    .path = absl::StrCat(PathOf(table, "tables"), "/credentials"),
    .delegates = true,
  };
  if (!plan.empty()) {
    AppendParameter(request.query, "planId", plan);
  }
  const auto response = Send(call, request);
  if (response.status != 200) {
    ThrowRefused(call, request, response);
  }
  return api::LoadCredentialsResponse::FromJSON(
           Parse(call, request, response)->GetRoot())
    .storage_credentials;
}

api::LoadTableResult IcebergRest::Create(RemoteCall& call,
                                         std::string_view schema,
                                         std::string_view body) {
  const IcebergRequest request{
    .method = Method::Post,
    .path = absl::StrCat(SchemaPath(schema), "/tables"),
    .body = body,
    .delegates = true,
    .once = true,
  };
  const auto response = Send(call, request);
  if (response.status == 0) {
    catalog::ThrowNotConfirmed(call.server, "new table");
  }
  if (response.status != 200) {
    ThrowRefused(call, request, response);
  }
  return api::LoadTableResult::FromJSON(
    Parse(call, request, response)->GetRoot());
}

IcebergOutcome IcebergRest::Change(RemoteCall& call, IcebergRequest request,
                                   std::string* conflict) {
  request.once = true;
  const auto response = Send(call, request);
  if (response.status == 0 || response.status >= 500) {
    return IcebergOutcome::Unknown;
  }
  if (response.Success()) {
    return IcebergOutcome::Done;
  }
  const auto error = ErrorOf(response);
  if (error && error->stack) {
    DUCKDB_LOG(call.session, duckdb::IcebergLogType, "%s",
               absl::StrJoin(*error->stack, "\n"));
  }
  auto reason = absl::StrCat(DescribeStatus(response.status), ": ",
                             error ? error->message : response.body);
  if (conflict && response.status == 409) {
    *conflict = std::move(reason);
    return IcebergOutcome::Conflict;
  }
  THROW_SQL_ERROR(
    ERR_CODE(SqlStateOf(response.status)),
    ERR_MSG("Failed to commit Iceberg transaction: server \"",
            call.server.header.name, "\" answered with ", reason),
    ERR_DETAIL("The request was ", irs::http::MethodName(request.method), " ",
               UrlOf(request), "."));
}

}  // namespace sdb::remote
