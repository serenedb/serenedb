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

#include "iresearch/httpfs/secrets.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cstdlib>
#include <initializer_list>
#include <iresearch/cloud/aws/credentials.hpp>
#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/gcp/credentials.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/httpfs/s3/config.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/secret.h"

namespace irs::httpfs {
namespace {

using duckdb::DefaultLogType;
using duckdb::Logger;
using duckdb::LogLevel;

constexpr const char* kPlainOptions[] = {
  "key_id",
  "secret",
  "session_token",
  "region",
  "endpoint",
  "kms_key_id",
  "use_ssl",
  "verify_ssl",
  "url_compatibility_mode",
  "requester_pays",
  "bearer_token",
  "user_project",
  "http_proxy",
  "http_proxy_username",
  "http_proxy_password",
  "extra_http_headers",
};
constexpr int64_t kRenewalMarginMs = 5 * 60 * 1000;
constexpr int64_t kFallbackLifetimeMs = 900 * 1000;

int64_t NowMs() {
  return duckdb::Timestamp::GetEpochMs(
    duckdb::Timestamp::GetCurrentTimestamp());
}

std::vector<std::string> DefaultScope(std::string_view type) {
  if (type == "s3") {
    return {"s3://", "s3n://", "s3a://"};
  }
  if (type == "r2") {
    return {"r2://"};
  }
  if (type == "gcs") {
    return {"gcs://", "gs://", "gcss://"};
  }
  return {""};
}

std::string Option(const duckdb::CreateSecretInput& input,
                   std::string_view name) {
  const auto it = input.options.find(name);
  return it == input.options.end() ? std::string{} : it->second.ToString();
}

std::unique_ptr<duckdb::KeyValueSecret> MakeSecret(
  const duckdb::CreateSecretInput& input) {
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    input.scope.empty() ? DefaultScope(input.type) : input.scope, input.type,
    input.provider, input.name);
  secret->redact_keys = {"secret",       "session_token",
                         "bearer_token", "sse_c_key",
                         "refresh_info", "http_proxy_password"};
  for (const auto* option : kPlainOptions) {
    secret->TrySetValue(option, input);
  }
  auto& values = secret->secret_map;
  if (const auto it = input.options.find("url_style");
      it != input.options.end()) {
    auto style = absl::AsciiStrToLower(it->second.ToString());
    s3::ParseStyle(style);
    values["url_style"] = std::move(style);
  }
  if (const auto it = input.options.find("sse_c_key");
      it != input.options.end()) {
    values["sse_c_key"] = s3::SseKey::Create(it->second.ToString()).key;
  }
  if (const auto it = input.options.find("account_id");
      it != input.options.end()) {
    values.try_emplace(
      "endpoint",
      absl::StrCat(it->second.ToString(), ".r2.cloudflarestorage.com"));
    values.try_emplace("url_style", "path");
  }
  return secret;
}

duckdb::Value MapToStruct(const duckdb::Value& map) {
  const auto& pairs = duckdb::MapValue::GetChildren(map);
  duckdb::child_list_t<duckdb::Value> fields;
  fields.reserve(pairs.size());
  for (const auto& entry : pairs) {
    const auto& pair = duckdb::StructValue::GetChildren(entry);
    fields.emplace_back(absl::AsciiStrToLower(pair[0].ToString()), pair[1]);
  }
  return duckdb::Value::STRUCT(std::move(fields));
}

duckdb::Value OptionsToStruct(const duckdb::CreateSecretInput& input) {
  duckdb::child_list_t<duckdb::Value> fields;
  fields.reserve(input.options.size());
  for (const auto& [name, value] : input.options) {
    fields.emplace_back(name, value);
  }
  return duckdb::Value::STRUCT(std::move(fields));
}

bool Refreshes(const duckdb::CreateSecretInput& input, bool fallback) {
  const auto text = Option(input, "refresh");
  const auto value = absl::AsciiStrToLower(text);
  if (value.empty()) {
    return fallback;
  }
  if (value == "auto" || value == "true" || value == "on" || value == "1") {
    return true;
  }
  if (value == "none" || value == "false" || value == "off" || value == "0") {
    return false;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Unknown REFRESH value '", text, "' for a ", input.provider,
            " secret: expected 'auto' ('true'/'on'/'1') or 'none' "
            "('false'/'off'/'0')"));
}

std::unique_ptr<duckdb::KeyValueSecret> CreateFromConfig(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto secret = MakeSecret(input);
  if (const auto it = input.options.find("refresh_info");
      it != input.options.end()) {
    if (input.options.contains("refresh")) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Can not set `refresh` and `refresh_info` at the same time"));
    }
    secret->secret_map["refresh_info"] = MapToStruct(it->second);
  } else if (Refreshes(input, false)) {
    secret->secret_map["refresh_info"] = OptionsToStruct(input);
  }
  return secret;
}

std::unique_ptr<duckdb::KeyValueSecret> CreateFromOptions(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  return MakeSecret(input);
}

http::Proxy Proxy(duckdb::ClientContext& context,
                  const duckdb::CreateSecretInput& input) {
  duckdb::ClientContextFileOpener opener{context};
  auto proxy = http::ReadOptions(&opener).proxy;
  if (const auto host = Option(input, "http_proxy"); !host.empty()) {
    http::ParseProxy(host, proxy);
  }
  if (const auto it = input.options.find("http_proxy_username");
      it != input.options.end()) {
    proxy.username = it->second.ToString();
  }
  if (const auto it = input.options.find("http_proxy_password");
      it != input.options.end()) {
    proxy.password = it->second.ToString();
  }
  return proxy;
}

std::string ChainError(const aws::ChainOptions& options) {
  const auto& chain = options.chain;
  const bool generates = chain == "sts" || chain == "sso" ||
                         chain == "instance" || chain == "container" ||
                         chain == "process" || chain == "web_identity" ||
                         !options.assume_role_arn.empty();
  auto message =
    absl::StrCat("Secret Validation Failure: during `",
                 generates ? "generate" : "create", "` using the following:\n");
  auto add = [&](std::string_view label, std::string_view value) {
    if (!value.empty()) {
      absl::StrAppend(&message, label, ": '", value, "'\n");
    }
  };
  add("Profile", options.profile);
  add("Credential Chain", options.chain);
  add("Role-arn", options.assume_role_arn);
  add("External-id", options.external_id);
  add("Web Identity Token File", options.web_identity_token_file);
  add("Session Name", options.session_name);
  return message;
}

std::unique_ptr<duckdb::KeyValueSecret> CreateFromChain(
  duckdb::ClientContext& context, duckdb::CreateSecretInput& input) {
  if (!duckdb::Settings::Get<duckdb::EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("The credential_chain provider cannot be used when external "
              "access is disabled (enable_external_access)"));
  }
  aws::ChainOptions options{
    .chain = absl::AsciiStrToLower(Option(input, "chain")),
    .profile = aws::ProfileName(Option(input, "profile")),
    .assume_role_arn = Option(input, "assume_role_arn"),
    .external_id = Option(input, "external_id"),
    .web_identity_token_file = Option(input, "web_identity_token_file"),
    .session_name = Option(input, "session_name"),
    .region = Option(input, "region"),
    .proxy = Proxy(context, input),
  };
  const auto validation = absl::AsciiStrToLower(Option(input, "validation"));
  if (!validation.empty() && validation != "exists" && validation != "none") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Unknown AWS validation mode: `", validation, "`"));
  }
  if (!options.assume_role_arn.empty() && options.chain.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Must pass CHAIN value when passing ASSUME_ROLE_ARN"));
  }
  const bool refreshes = Refreshes(input, true);
  if (options.region.empty()) {
    options.region = aws::ResolveRegion(options.profile);
  }
  if (options.region.empty()) {
    DUCKDB_LOG_WARNING(
      context,
      "Set region explicitly using REGION 'us-east-1' in your CREATE SECRET "
      "statement, adding a region to your profile in ~/.aws/config or "
      "configure the AWS_REGION or AWS_DEFAULT_REGION environment variables.");
  }
  const auto credentials = aws::SharedProvider(options)->Current();
  if (!credentials && validation != "none") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(ChainError(options)));
  }
  auto secret = MakeSecret(input);
  auto& values = secret->secret_map;
  if (!options.region.empty()) {
    values.try_emplace("region", options.region);
  }
  if (refreshes) {
    values["refresh_info"] = OptionsToStruct(input);
  }
  if (credentials) {
    values.try_emplace("key_id", credentials->access_key_id);
    values.try_emplace("secret", credentials->secret_access_key);
    values.try_emplace("session_token", credentials->session_token);
    values["expiration_epoch_ms"] = duckdb::Value::BIGINT(
      credentials->expiration != 0 ? credentials->expiration * 1000
                                   : NowMs() + kFallbackLifetimeMs);
  }
  if (input.type == "s3") {
    if (auto endpoint = aws::EndpointUrl("s3", options.profile);
        !endpoint.empty()) {
      values.try_emplace("endpoint", std::move(endpoint));
    }
  } else if (input.type == "r2" && Option(input, "url_style").empty()) {
    values["url_style"] = "path";
  }
  return secret;
}

std::string Required(const duckdb::CreateSecretInput& input,
                     std::string_view name) {
  auto value = Option(input, name);
  if (value.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(absl::AsciiStrToUpper(input.provider),
                            " provider requires '", name, "' parameter"));
  }
  return value;
}

std::unique_ptr<duckdb::KeyValueSecret> CreateGoogle(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    input.scope, input.type, input.provider, input.name);
  secret->redact_keys = {"access_token", "service_account_key_path"};
  auto& values = secret->secret_map;
  if (input.provider == "service_account") {
    auto path = Required(input, "service_account_key_path");
    gcp::FromFile(path);
    values["service_account_key_path"] = std::move(path);
  } else if (input.provider == "access_token") {
    values["access_token"] = Required(input, "access_token");
  }
  for (const auto* name : {"project_id", "service_account_email"}) {
    if (auto value = Option(input, name); !value.empty()) {
      values[name] = std::move(value);
    }
  }
  return secret;
}

std::unique_ptr<duckdb::KeyValueSecret> TokenSecret(
  const duckdb::CreateSecretInput& input, std::string token) {
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    input.scope.empty() ? std::vector<std::string>{"hf://"} : input.scope,
    input.type, input.provider, input.name);
  secret->secret_map["token"] = std::move(token);
  secret->redact_keys = {"token"};
  return secret;
}

std::unique_ptr<duckdb::KeyValueSecret> CreateHfFromConfig(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  return TokenSecret(input, Option(input, "token"));
}

std::optional<std::string> FirstLine(const std::string& path) {
  const auto content = cloud::ReadFile(path);
  if (!content) {
    return std::nullopt;
  }
  auto line = std::string_view{*content}.substr(0, content->find('\n'));
  if (line.ends_with('\r')) {
    line.remove_suffix(1);
  }
  return std::string{line};
}

std::string RequireFirstLine(const std::string& path, std::string_view source) {
  auto line = FirstLine(path);
  if (!line) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FILE),
      ERR_MSG("Failed to read token path '", path, "'", source, "."));
  }
  return std::move(*line);
}

std::unique_ptr<duckdb::KeyValueSecret> CreateHfFromChain(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  if (const char* token = std::getenv("HF_TOKEN")) {
    return TokenSecret(input, token);
  }
  if (const char* path = std::getenv("HF_TOKEN_PATH")) {
    return TokenSecret(
      input,
      RequireFirstLine(path, " fetched from HF_TOKEN_PATH env variable"));
  }
  if (const char* home = std::getenv("HF_HOME")) {
    return TokenSecret(
      input, RequireFirstLine(absl::StrCat(home, "/token"),
                              " constructed using the HF_HOME variable: "
                              "'$HF_HOME/token'"));
  }
  return TokenSecret(
    input, FirstLine(cloud::HomePath(".cache/huggingface/token")).value_or(""));
}

void AddText(duckdb::named_parameter_type_map_t& parameters,
             std::initializer_list<const char*> names) {
  for (const auto* name : names) {
    parameters.emplace(name, duckdb::LogicalType::VARCHAR);
  }
}

duckdb::named_parameter_type_map_t RequestParameters(std::string_view type) {
  duckdb::named_parameter_type_map_t parameters{
    {"use_ssl", duckdb::LogicalType::BOOLEAN},
    {"url_compatibility_mode", duckdb::LogicalType::BOOLEAN},
    {"requester_pays", duckdb::LogicalType::BOOLEAN},
  };
  AddText(parameters,
          {"key_id", "secret", "region", "session_token", "endpoint",
           "url_style", "kms_key_id", "http_proxy", "http_proxy_password",
           "http_proxy_username"});
  if (type == "s3") {
    AddText(parameters, {"sse_c_key"});
  } else if (type == "r2") {
    AddText(parameters, {"account_id"});
  } else if (type == "gcs") {
    AddText(parameters, {"user_project"});
  }
  return parameters;
}

std::vector<sdb::catalog::SecretProvider> RequestProviders(
  std::string_view type) {
  auto config = RequestParameters(type);
  const auto text_map = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                                 duckdb::LogicalType::VARCHAR);
  config.emplace("verify_ssl", duckdb::LogicalType::BOOLEAN);
  config.emplace("extra_http_headers", text_map);
  config.emplace("refresh_info", text_map);
  AddText(config, {"refresh"});

  auto chain = RequestParameters(type);
  const bool google = type == "gcs";
  if (google) {
    AddText(config, {"bearer_token"});
  } else {
    AddText(chain, {"refresh", "chain", "profile", "validation",
                    "assume_role_arn", "external_id", "web_identity_token_file",
                    "session_name"});
  }
  return {
    {"config", &CreateFromConfig, std::move(config)},
    {"credential_chain", google ? &CreateFromOptions : &CreateFromChain,
     std::move(chain)},
    {"none", &CreateFromOptions, {}},
  };
}

std::vector<sdb::catalog::SecretProvider> GoogleProviders() {
  duckdb::named_parameter_type_map_t chain;
  AddText(chain, {"project_id"});
  auto account = chain;
  AddText(account, {"service_account_key_path", "service_account_email"});
  auto token = chain;
  AddText(token, {"access_token"});
  return {
    {"credential_chain", &CreateGoogle, std::move(chain)},
    {"service_account", &CreateGoogle, std::move(account)},
    {"access_token", &CreateGoogle, std::move(token)},
  };
}

std::vector<sdb::catalog::SecretProvider> HfProviders() {
  duckdb::named_parameter_type_map_t config;
  AddText(config, {"token"});
  return {
    {"config", &CreateHfFromConfig, std::move(config)},
    {"credential_chain", &CreateHfFromChain, {}},
  };
}

}  // namespace

bool Expiring(const duckdb::KeyValueSecret& secret) {
  duckdb::Value expiration;
  return secret.TryGetValue("expiration_epoch_ms", expiration) &&
         !expiration.IsNull() &&
         NowMs() + kRenewalMarginMs >= expiration.GetValue<int64_t>();
}

void RegisterSecrets(duckdb::BuiltinFunctions& loader) {
  const auto add = [&](std::string_view name,
                       std::vector<sdb::catalog::SecretProvider> providers) {
    auto type = std::make_shared<sdb::catalog::SecretTypeDefinition>();
    type->module = "httpfs";
    type->providers = std::move(providers);
    loader.Add(sdb::catalog::Kind::SecretType, name, std::move(type));
  };
  for (const auto* type : {"s3", "r2", "gcs", "aws"}) {
    add(type, RequestProviders(type));
  }
  add("gcp", GoogleProviders());
  add("huggingface", HfProviders());
}

}  // namespace irs::httpfs
