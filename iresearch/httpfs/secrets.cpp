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

#include <absl/base/no_destructor.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/cloud/aws/credentials.hpp>
#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/gcp/credentials.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/httpfs/s3/config.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/secret/secret_manager.hpp>
#include <iresearch/main/settings.hpp>

namespace irs::httpfs {
namespace {

using duckdb::DefaultLogType;
using duckdb::Logger;
using duckdb::LogLevel;

constexpr const char* kS3Types[] = {"s3", "r2", "gcs", "aws"};
constexpr std::string_view kCredentialKeys[] = {
  "key_id",         "secret",       "session_token",
  "region",         "endpoint",     "kms_key_id",
  "url_style",      "use_ssl",      "url_compatibility_mode",
  "requester_pays", "bearer_token", "user_project",
  "account_id",     "sse_c_key"};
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

std::unique_ptr<duckdb::KeyValueSecret> MakeSecret(
  const duckdb::CreateSecretInput& input) {
  auto scope = input.scope.empty()
                 ? DefaultScope(static_cast<const std::string&>(input.type))
                 : input.scope;
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    std::move(scope), input.type, input.provider, input.name);
  secret->redact_keys = {"secret", "session_token", "http_proxy_password"};
  return secret;
}

duckdb::Value MapToStruct(const duckdb::Value& map) {
  duckdb::child_list_t<duckdb::Value> fields;
  for (const auto& child : duckdb::MapValue::GetChildren(map)) {
    const auto& pair = duckdb::StructValue::GetChildren(child);
    if (pair.size() != 2) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid input passed to refresh_info"));
    }
    fields.emplace_back(pair[0].ToString(), pair[1]);
  }
  return duckdb::Value::STRUCT(std::move(fields));
}

duckdb::Value OptionsToStruct(const duckdb::CreateSecretInput& input) {
  duckdb::child_list_t<duckdb::Value> fields;
  for (const auto& [name, value] : input.options) {
    fields.emplace_back(absl::AsciiStrToLower(name), value);
  }
  return duckdb::Value::STRUCT(std::move(fields));
}

void SetBoolean(duckdb::KeyValueSecret& secret, const std::string& name,
                const duckdb::Value& value) {
  if (value.type() != duckdb::LogicalType::BOOLEAN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Invalid type passed to secret option: '", name,
                            "', found '", value.type().ToString(),
                            "', expected: 'BOOLEAN'"));
  }
  secret.secret_map[duckdb::Identifier{name}] =
    duckdb::Value::BOOLEAN(value.GetValue<bool>());
}

void SetSseKey(duckdb::KeyValueSecret& secret, const duckdb::Value& value) {
  secret.secret_map["sse_c_key"] = s3::SseKey::Create(value.ToString()).key;
  secret.redact_keys.insert("sse_c_key");
  secret.redact_keys.insert("refresh_info");
}

bool ApplyCommon(const duckdb::CreateSecretInput& input,
                 duckdb::KeyValueSecret& secret, const std::string& name,
                 const duckdb::Value& value) {
  const auto& type = static_cast<const std::string&>(input.type);
  if (name == "key_id" || name == "secret" || name == "http_proxy" ||
      name == "http_proxy_password" || name == "http_proxy_username" ||
      name == "extra_http_headers") {
    secret.secret_map[duckdb::Identifier{name}] = value;
  } else if (name == "region" || name == "session_token" ||
             name == "endpoint" || name == "kms_key_id") {
    secret.secret_map[duckdb::Identifier{name}] = value.ToString();
  } else if (name == "url_style") {
    auto style = absl::AsciiStrToLower(value.ToString());
    s3::ParseStyle(style);
    secret.secret_map["url_style"] = std::move(style);
  } else if (name == "use_ssl" || name == "verify_ssl" ||
             name == "url_compatibility_mode" || name == "requester_pays") {
    SetBoolean(secret, name, value);
  } else if (name == "sse_c_key" && type == "s3") {
    SetSseKey(secret, value);
  } else if (name == "account_id" && type == "r2") {
  } else if (name == "bearer_token" && type == "gcs") {
    secret.secret_map["bearer_token"] = value.ToString();
    secret.redact_keys.insert("bearer_token");
  } else if (name == "user_project" && type == "gcs") {
    secret.secret_map["user_project"] = value.ToString();
  } else {
    return false;
  }
  return true;
}

void ApplyDefaults(const duckdb::CreateSecretInput& input,
                   duckdb::KeyValueSecret& secret) {
  if (static_cast<const std::string&>(input.type) != "r2") {
    return;
  }
  auto account = input.options.find("account_id");
  if (account == input.options.end()) {
    return;
  }
  secret.secret_map["endpoint"] =
    absl::StrCat(account->second.ToString(), ".r2.cloudflarestorage.com");
  secret.secret_map["url_style"] = "path";
}

std::unique_ptr<duckdb::BaseSecret> CreateFromConfig(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto secret = MakeSecret(input);
  ApplyDefaults(input, *secret);
  bool refresh = false;
  for (const auto& [option, value] : input.options) {
    const auto name = absl::AsciiStrToLower(option);
    if (name == "refresh" || name == "refresh_info") {
      if (refresh) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Can not set `refresh` and `refresh_info` at the same time"));
      }
      refresh = name == "refresh_info" ||
                absl::AsciiStrToLower(value.GetValue<std::string>()) == "auto";
      secret->redact_keys.insert("refresh_info");
      if (name == "refresh") {
        secret->secret_map["refresh"] = duckdb::Value{"auto"};
        secret->secret_map["refresh_info"] = OptionsToStruct(input);
      } else {
        secret->secret_map["refresh_info"] = MapToStruct(value);
      }
      continue;
    }
    if (!ApplyCommon(input, *secret, name, value)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Unknown named parameter passed to CreateSecretFunctionInternal: ",
                name));
    }
  }
  return secret;
}

std::unique_ptr<duckdb::BaseSecret> CreateWithoutCredentials(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  return MakeSecret(input);
}

std::string Parameter(const duckdb::CreateSecretInput& input,
                      std::string_view name) {
  auto it = input.options.find(std::string{name});
  return it == input.options.end() ? std::string{} : it->second.ToString();
}

http::Proxy Proxy(duckdb::ClientContext& context,
                  const duckdb::CreateSecretInput& input) {
  duckdb::ClientContextFileOpener opener{context};
  auto proxy = http::ReadOptions(&opener).proxy;
  if (const auto host = Parameter(input, "http_proxy"); !host.empty()) {
    http::ParseProxy(host, proxy);
  }
  if (auto it = input.options.find("http_proxy_username");
      it != input.options.end()) {
    proxy.username = it->second.ToString();
  }
  if (auto it = input.options.find("http_proxy_password");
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

std::unique_ptr<duckdb::BaseSecret> CreateFromChain(
  duckdb::ClientContext& context, duckdb::CreateSecretInput& input) {
  if (!duckdb::Settings::Get<duckdb::EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("The credential_chain provider cannot be used when external "
              "access is disabled (enable_external_access)"));
  }
  aws::ChainOptions options{
    .chain = absl::AsciiStrToLower(Parameter(input, "chain")),
    .profile = aws::ProfileName(Parameter(input, "profile")),
    .assume_role_arn = Parameter(input, "assume_role_arn"),
    .external_id = Parameter(input, "external_id"),
    .web_identity_token_file = Parameter(input, "web_identity_token_file"),
    .session_name = Parameter(input, "session_name"),
    .region = Parameter(input, "region"),
    .proxy = Proxy(context, input),
  };
  const auto validation = absl::AsciiStrToLower(Parameter(input, "validation"));
  if (!validation.empty() && validation != "exists" && validation != "none") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Unknown AWS validation mode: `", validation, "`"));
  }
  if (!options.assume_role_arn.empty() && options.chain.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Must pass CHAIN value when passing ASSUME_ROLE_ARN"));
  }
  const auto refresh_text = Parameter(input, "refresh");
  const auto refresh = absl::AsciiStrToLower(refresh_text);
  bool refreshing = true;
  if (refresh == "none" || refresh == "false" || refresh == "off" ||
      refresh == "0") {
    refreshing = false;
  } else if (!refresh.empty() && refresh != "auto" && refresh != "true" &&
             refresh != "on" && refresh != "1") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Unknown REFRESH value '", refresh_text,
              "' for a credential_chain secret: expected 'auto' "
              "('true'/'on'/'1') or 'none' ('false'/'off'/'0')"));
  }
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
  auto credentials = aws::SharedProvider(options)->Current();
  if (!credentials && validation != "none") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                    ERR_MSG(ChainError(options)));
  }
  const auto& type = static_cast<const std::string&>(input.type);
  auto secret = MakeSecret(input);
  if (!options.region.empty()) {
    secret->secret_map["region"] = options.region;
  }
  if (refreshing) {
    secret->secret_map["refresh_info"] = OptionsToStruct(input);
    secret->redact_keys.insert("refresh_info");
  }
  if (credentials) {
    secret->secret_map["key_id"] = credentials->access_key_id;
    secret->secret_map["secret"] = credentials->secret_access_key;
    secret->secret_map["session_token"] = credentials->session_token;
    secret->secret_map["expiration_epoch_ms"] = duckdb::Value::BIGINT(
      credentials->expiration != 0 ? credentials->expiration * 1000
                                   : NowMs() + kFallbackLifetimeMs);
  }
  if (type == "s3") {
    if (auto endpoint = aws::EndpointUrl("s3", options.profile);
        !endpoint.empty()) {
      secret->secret_map["endpoint"] = std::move(endpoint);
    }
  }
  for (const auto name :
       {"key_id", "secret", "region", "endpoint", "session_token", "url_style",
        "use_ssl", "requester_pays", "url_compatibility_mode", "http_proxy",
        "http_proxy_username", "http_proxy_password", "kms_key_id"}) {
    if (auto it = input.options.find(name); it != input.options.end()) {
      ApplyCommon(input, *secret, name, it->second);
    }
  }
  if (auto it = input.options.find("sse_c_key"); it != input.options.end()) {
    SetSseKey(*secret, it->second);
  }
  if (type == "r2") {
    ApplyDefaults(input, *secret);
  }
  auto style = secret->secret_map.find("url_style");
  if ((type == "gcs" || type == "r2") &&
      (style == secret->secret_map.end() || style->second.ToString().empty())) {
    secret->secret_map["url_style"] = "path";
  }
  return secret;
}

std::unique_ptr<duckdb::BaseSecret> CreateGcsChain(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto secret = MakeSecret(input);
  for (const auto& [option, value] : input.options) {
    const auto name = absl::AsciiStrToLower(option);
    if (!ApplyCommon(input, *secret, name, value)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Unknown named parameter passed to CreateSecretFunctionInternal: ",
                name));
    }
  }
  return secret;
}

std::unique_ptr<duckdb::BaseSecret> CreateGoogle(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    input.scope, input.type, input.provider, input.name);
  const auto provider =
    absl::AsciiStrToLower(static_cast<const std::string&>(input.provider));
  auto require = [&](std::string_view name, std::string_view label) {
    auto value = Parameter(input, name);
    if (value.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(label, " provider requires '", name,
                              "' parameter"));
    }
    return value;
  };
  if (provider == "service_account") {
    auto path = require("service_account_key_path", "SERVICE_ACCOUNT");
    gcp::FromFile(path);
    secret->secret_map["service_account_key_path"] = std::move(path);
    secret->redact_keys.insert("service_account_key_path");
  } else if (provider == "access_token") {
    secret->secret_map["access_token"] =
      require("access_token", "ACCESS_TOKEN");
    secret->redact_keys.insert("access_token");
  }
  for (const auto* name : {"project_id", "service_account_email"}) {
    if (auto value = Parameter(input, name); !value.empty()) {
      secret->secret_map[name] = std::move(value);
    }
  }
  secret->secret_map["provider"] = provider;
  return secret;
}

void SetCommonParameters(duckdb::CreateSecretFunction& function,
                         std::string_view type) {
  auto& parameters = function.named_parameters;
  parameters["key_id"] = duckdb::LogicalType::VARCHAR;
  parameters["secret"] = duckdb::LogicalType::VARCHAR;
  parameters["region"] = duckdb::LogicalType::VARCHAR;
  parameters["session_token"] = duckdb::LogicalType::VARCHAR;
  parameters["endpoint"] = duckdb::LogicalType::VARCHAR;
  parameters["url_style"] = duckdb::LogicalType::VARCHAR;
  parameters["use_ssl"] = duckdb::LogicalType::BOOLEAN;
  parameters["url_compatibility_mode"] = duckdb::LogicalType::BOOLEAN;
  parameters["requester_pays"] = duckdb::LogicalType::BOOLEAN;
  parameters["kms_key_id"] = duckdb::LogicalType::VARCHAR;
  parameters["refresh"] = duckdb::LogicalType::VARCHAR;
  parameters["http_proxy"] = duckdb::LogicalType::VARCHAR;
  parameters["http_proxy_password"] = duckdb::LogicalType::VARCHAR;
  parameters["http_proxy_username"] = duckdb::LogicalType::VARCHAR;
  if (type == "s3") {
    parameters["sse_c_key"] = duckdb::LogicalType::VARCHAR;
  } else if (type == "r2") {
    parameters["account_id"] = duckdb::LogicalType::VARCHAR;
  }
}

std::unique_ptr<duckdb::BaseSecret> TokenSecret(
  const duckdb::CreateSecretInput& input, std::string token) {
  auto scope = input.scope;
  if (scope.empty()) {
    scope.push_back("hf://");
  }
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    std::move(scope), input.type, input.provider, input.name);
  secret->secret_map["token"] = std::move(token);
  secret->redact_keys = {"token"};
  return secret;
}

std::unique_ptr<duckdb::BaseSecret> CreateHfFromConfig(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  return TokenSecret(input, Parameter(input, "token"));
}

std::optional<std::string> FirstLine(const std::string& path) {
  auto content = cloud::ReadFile(path);
  if (!content) {
    return std::nullopt;
  }
  auto line = std::string_view{*content}.substr(0, content->find('\n'));
  if (!line.empty() && line.back() == '\r') {
    line.remove_suffix(1);
  }
  return std::string{line};
}

std::string RequireFirstLine(const std::string& path, std::string_view source) {
  auto line = FirstLine(path);
  if (!line) {
    throw duckdb::IOException("Failed to read token path '%s'%s.", path,
                              std::string{source});
  }
  return std::move(*line);
}

std::unique_ptr<duckdb::BaseSecret> CreateHfFromChain(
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

duckdb::CreateSecretInput RefreshInput(const duckdb::SecretEntry& entry,
                                       const duckdb::Value& refresh_info) {
  const auto& secret = entry.secret->Cast<duckdb::KeyValueSecret>();
  duckdb::CreateSecretInput result;
  result.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
  result.persist_type = entry.persist_type;
  result.type = secret.GetType();
  result.name = secret.GetName();
  result.provider = duckdb::Identifier{secret.GetProvider()};
  if (result.persist_type != duckdb::SecretPersistType::TRANSACTION) {
    result.storage_type = duckdb::Identifier{entry.storage_mode};
  }
  result.scope = secret.GetScope();
  const auto& children = duckdb::StructValue::GetChildren(refresh_info);
  for (size_t i = 0; i != children.size(); ++i) {
    const auto& key = duckdb::StructType::GetChildName(refresh_info.type(), i);
    result.options[key.GetIdentifierName()] = children[i];
  }
  return result;
}

bool Changed(const duckdb::KeyValueSecret& before,
             const duckdb::KeyValueSecret& after) {
  for (const auto key : kCredentialKeys) {
    duckdb::Value old_value;
    duckdb::Value new_value;
    const auto had = before.TryGetValue(duckdb::Identifier{key}, old_value);
    const auto has = after.TryGetValue(duckdb::Identifier{key}, new_value);
    if (had != has ||
        (had && !duckdb::Value::NotDistinctFrom(old_value, new_value))) {
      return true;
    }
  }
  return false;
}

void RegisterType(duckdb::BuiltinFunctions& loader, const char* name) {
  duckdb::SecretType type;
  type.name = duckdb::Identifier{name};
  type.deserializer =
    duckdb::KeyValueSecret::Deserialize<duckdb::KeyValueSecret>;
  type.default_provider = "config";
  type.extension = "httpfs";
  loader.AddSecretType(type);
}

}  // namespace

absl::Mutex& SecretRefreshMutex() {
  static absl::NoDestructor<absl::Mutex> mutex;
  return *mutex;
}

bool Expiring(int64_t expiration_ms) {
  return NowMs() + kRefreshMarginMs >= expiration_ms;
}

bool Expiring(const duckdb::KeyValueSecret& secret) {
  duckdb::Value expiration;
  return secret.TryGetValue("expiration_epoch_ms", expiration) &&
         !expiration.IsNull() && Expiring(expiration.GetValue<int64_t>());
}

bool RefreshSecret(duckdb::ClientContext& context,
                   const duckdb::SecretEntry& entry) {
  const auto& secret = entry.secret->Cast<duckdb::KeyValueSecret>();
  duckdb::Value refresh_info;
  if (!secret.TryGetValue("refresh_info", refresh_info)) {
    return false;
  }
  auto input = RefreshInput(entry, refresh_info);
  try {
    auto created = context.db->GetSecretManager().CreateSecret(context, input);
    const auto& fresh = created->secret->Cast<duckdb::KeyValueSecret>();
    if (Changed(secret, fresh)) {
      DUCKDB_LOG_DEBUG(
        context, "Successfully refreshed secret: %s, new key_id: %s",
        secret.GetName(), fresh.TryGetValue("key_id").ToString());
    }
    return true;
  } catch (std::exception& ex) {
    duckdb::ErrorData error{ex};
    auto message =
      absl::StrCat("Exception thrown while trying to refresh secret ",
                   duckdb::SQLQuotedIdentifier::ToString(secret.GetName()),
                   ". To fix this, please recreate or remove the secret and "
                   "try again. Error: '",
                   error.Message(), "'");
    if (error.Type() == duckdb::ExceptionType::INVALID) {
      THROW_SQL_ERROR(ERR_CODE(error.Code()), ERR_MSG(std::move(message)));
    }
    throw duckdb::Exception(error.Type(), message);
  }
}

bool RefreshSecrets(duckdb::ClientContext& context, std::string_view path,
                    bool expiring_only) {
  auto transaction =
    duckdb::CatalogTransaction::GetSystemCatalogTransaction(context);
  auto& manager = context.db->GetSecretManager();
  const std::string target{path};
  bool refreshed = false;
  for (const auto* type : kS3Types) {
    auto match = manager.LookupSecret(transaction, target, type);
    if (!match.HasMatch()) {
      continue;
    }
    if (expiring_only &&
        !Expiring(match.secret_entry->secret->Cast<duckdb::KeyValueSecret>())) {
      continue;
    }
    refreshed |= RefreshSecret(context, *match.secret_entry);
  }
  return refreshed;
}

void RegisterSecrets(duckdb::BuiltinFunctions& loader) {
  for (const auto* type : kS3Types) {
    RegisterType(loader, type);
    duckdb::CreateSecretFunction config{type, "config", CreateFromConfig, {}};
    SetCommonParameters(config, type);
    config.named_parameters["verify_ssl"] = duckdb::LogicalType::BOOLEAN;
    config.named_parameters["extra_http_headers"] = duckdb::LogicalType::MAP(
      duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR);
    config.named_parameters["refresh_info"] = duckdb::LogicalType::MAP(
      duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR);
    if (std::string_view{type} == "gcs") {
      config.named_parameters["bearer_token"] = duckdb::LogicalType::VARCHAR;
      config.named_parameters["user_project"] = duckdb::LogicalType::VARCHAR;
    }
    loader.AddFunction(config);

    const bool google = std::string_view{type} == "gcs";
    duckdb::CreateSecretFunction chain{
      type, "credential_chain", google ? CreateGcsChain : CreateFromChain, {}};
    SetCommonParameters(chain, type);
    if (google) {
      chain.named_parameters["user_project"] = duckdb::LogicalType::VARCHAR;
    } else {
      for (const auto* name :
           {"chain", "profile", "validation", "assume_role_arn", "external_id",
            "web_identity_token_file", "session_name"}) {
        chain.named_parameters[name] = duckdb::LogicalType::VARCHAR;
      }
    }
    loader.AddFunction(chain);

    duckdb::CreateSecretFunction none{
      type, "none", CreateWithoutCredentials, {}};
    loader.AddFunction(none);
  }

  duckdb::SecretType google;
  google.name = duckdb::Identifier{"gcp"};
  google.deserializer =
    duckdb::KeyValueSecret::Deserialize<duckdb::KeyValueSecret>;
  google.default_provider = "credential_chain";
  google.extension = "httpfs";
  loader.AddSecretType(google);
  for (const auto* provider :
       {"credential_chain", "service_account", "access_token"}) {
    duckdb::CreateSecretFunction function{"gcp", provider, CreateGoogle, {}};
    function.named_parameters["project_id"] = duckdb::LogicalType::VARCHAR;
    if (std::string_view{provider} == "service_account") {
      function.named_parameters["service_account_key_path"] =
        duckdb::LogicalType::VARCHAR;
      function.named_parameters["service_account_email"] =
        duckdb::LogicalType::VARCHAR;
    } else if (std::string_view{provider} == "access_token") {
      function.named_parameters["access_token"] = duckdb::LogicalType::VARCHAR;
    }
    loader.AddFunction(function);
  }

  RegisterType(loader, "huggingface");
  duckdb::CreateSecretFunction hf_config{
    "huggingface", "config", CreateHfFromConfig, {}};
  hf_config.named_parameters["token"] = duckdb::LogicalType::VARCHAR;
  loader.AddFunction(hf_config);
  duckdb::CreateSecretFunction hf_chain{
    "huggingface", "credential_chain", CreateHfFromChain, {}};
  loader.AddFunction(hf_chain);
}

}  // namespace irs::httpfs
