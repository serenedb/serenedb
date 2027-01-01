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

#include "server/remote/files/settings.hpp"

#include <chrono>
#include <cstdlib>
#include <string_view>

#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/network/http/client_settings.hpp"
#include "server/remote/files/s3/config.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/file_opener.hpp"
#include "server/session/settings/settings.hpp"

namespace irs::httpfs {
namespace {

bool Disabled(const duckdb::Value& value) {
  return !value.IsNull() && !duckdb::BooleanValue::Get(value);
}

void AtLeastOne(const duckdb::Value& value, std::string_view setting) {
  if (duckdb::UBigIntValue::Get(value) == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(setting, " must be at least 1"));
  }
}

void SetFromEnvironment(duckdb::RuntimeConfig& config, const char* setting,
                        const char* variable) {
  const char* value = std::getenv(variable);
  if (!value) {
    return;
  }
  config.SetOptionByName(setting, duckdb::Value{value});
}

}  // namespace

http::Options HttpOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                          std::string_view path,
                          std::span<const char* const> secret_types) {
  auto options = http::ReadOptions(opener);
  if (!opener) {
    return options;
  }
  if (!Setting<duckdb::HttpfsConnectionCachingSetting>(opener)) {
    options.keep_alive = false;
  }
  if (secret_types.empty()) {
    return options;
  }
  duckdb::KeyValueSecretReader reader{*opener, path, secret_types};
  duckdb::Value value;
  if (reader.TryGetSecretKey("http_proxy", value) && !value.IsNull()) {
    if (const auto proxy = value.ToString(); !proxy.empty()) {
      http::ParseProxy(proxy, options.proxy);
    }
  }
  if (reader.TryGetSecretKey("verify_ssl", value) && !value.IsNull()) {
    options.verify = value.GetValue<bool>();
  }
  reader.TryGetSecretKey("http_proxy_username", options.proxy.username);
  reader.TryGetSecretKey("http_proxy_password", options.proxy.password);
  reader.TryGetSecretKey("bearer_token", options.bearer_token);
  if (reader.TryGetSecretKey("extra_http_headers", value)) {
    http::MergeHeaders(value, options.extra_headers);
  }
  return options;
}

bool OpensAnyFile(duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const auto session = duckdb::FileOpener::TryGetClientContext(opener);
  return !session || sdb::ConnectionContext::Get(*session).OpensAnyFile();
}

void ApplyEnvironment(duckdb::RuntimeConfig& config) {
  SetFromEnvironment(config, "s3_region", "AWS_DEFAULT_REGION");
  SetFromEnvironment(config, "s3_region", "AWS_REGION");
  SetFromEnvironment(config, "s3_endpoint", "SDB_S3_ENDPOINT");
  SetFromEnvironment(config, "s3_use_ssl", "SDB_S3_USE_SSL");
  SetFromEnvironment(config, "s3_url_style", "SDB_S3_URL_STYLE");
  SetFromEnvironment(config, "s3_kms_key_id", "SDB_S3_KMS_KEY_ID");
  SetFromEnvironment(config, "s3_requester_pays", "SDB_S3_REQUESTER_PAYS");
}

}  // namespace irs::httpfs
namespace duckdb {

Value HttpTimeoutSetting::GetDefault() {
  return Value::UBIGINT(
    static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(
                            irs::http::Options{}.timeout)
                            .count()));
}

Value HttpConnectTimeoutMsSetting::GetDefault() {
  return Value::UBIGINT(
    static_cast<uint64_t>(irs::http::Options{}.connect_timeout.count()));
}

Value HttpRetriesSetting::GetDefault() {
  return Value::UBIGINT(irs::http::Options{}.retries);
}

Value HttpRetryWaitMsSetting::GetDefault() {
  return Value::UBIGINT(
    static_cast<uint64_t>(irs::http::Options{}.retry_wait.count()));
}

Value HttpRetryBackoffSetting::GetDefault() {
  return Value::FLOAT(irs::http::Options{}.retry_backoff);
}

Value HttpKeepAliveSetting::GetDefault() {
  return Value::BOOLEAN(irs::http::Options{}.keep_alive);
}

Value ExtraHttpHeadersSetting::GetDefault() {
  return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, {}, {});
}

void ExtraHttpHeadersSetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  std::vector<std::pair<std::string, std::string>> headers;
  irs::http::MergeHeaders(parameter, headers);
}

void CaCertFileSetting::OnSet(SettingCallbackInfo& info, Value& parameter) {
  const auto& value = StringValue::Get(parameter);
  if (value.empty()) {
    return;
  }
  LocalFileSystem fs;
  if (!info.context) {
    parameter = Value{fs.CanonicalizePath(value, nullptr)};
    return;
  }
  sdb::ConnectionFileOpener opener{sdb::ConnectionContext::Get(*info.context)};
  parameter = Value{fs.CanonicalizePath(value, &opener)};
}

void S3UrlStyleSetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  irs::httpfs::s3::ParseStyle(StringValue::Get(parameter));
}

Value S3UrlSchemeAliasesSetting::GetDefault() {
  return Value::LIST(LogicalType::VARCHAR, std::vector<Value>{});
}

void S3UrlSchemeAliasesSetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  parameter = irs::httpfs::s3::NormalizeAliases(parameter);
}

Value S3ListConcurrencySetting::GetDefault() {
  return Value::UBIGINT(irs::httpfs::kListConcurrency);
}

void S3ListConcurrencySetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  irs::httpfs::AtLeastOne(parameter, Name);
}

Value S3UploaderPartsInFlightSetting::GetDefault() {
  return Value::UBIGINT(irs::httpfs::kPartsInFlight);
}

void S3UploaderPartsInFlightSetting::OnSet(SettingCallbackInfo&,
                                           Value& parameter) {
  irs::httpfs::AtLeastOne(parameter, Name);
}

void S3EnableDeprecatedUrlParametersSetting::OnSet(SettingCallbackInfo& info,
                                                   Value& parameter) {
  if (!irs::httpfs::Disabled(parameter) &&
      irs::httpfs::Disabled(Settings::Find(info.config, SettingIndex).value)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
      ERR_MSG(Name, " cannot be changed after being explicitly disabled"));
  }
}

}  // namespace duckdb
