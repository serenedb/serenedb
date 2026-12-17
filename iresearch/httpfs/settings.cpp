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

#include "iresearch/httpfs/settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <chrono>
#include <cstdlib>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/httpfs/s3/config.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/secret/secret.hpp>
#include <iresearch/main/settings.hpp>

namespace irs::httpfs {
namespace {

void MergeHeaders(const duckdb::Value& headers, http::Options& options) {
  if (headers.IsNull()) {
    return;
  }
  if (headers.type().id() != duckdb::LogicalTypeId::MAP) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("extra_http_headers must be a MAP(VARCHAR, VARCHAR), got \"",
              headers.type().ToString(), "\""));
  }
  for (const auto& child : duckdb::MapValue::GetChildren(headers)) {
    const auto& pair = duckdb::StructValue::GetChildren(child);
    auto name = pair[0].GetValue<std::string>();
    if (pair[1].IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("extra_http_headers value for \"", name,
                              "\" must not be NULL"));
    }
    auto value = pair[1].GetValue<std::string>();
    auto it = absl::c_find_if(options.extra_headers, [&](const auto& header) {
      return absl::EqualsIgnoreCase(header.first, name);
    });
    if (it != options.extra_headers.end()) {
      it->second = std::move(value);
    } else {
      options.extra_headers.emplace_back(std::move(name), std::move(value));
    }
  }
}

bool Disabled(const duckdb::Value& value) {
  return !value.IsNull() && !value.GetValue<bool>();
}

void ChangeUrlParameters(duckdb::DBConfig& config, const duckdb::Value& next) {
  duckdb::Value current;
  if (!Disabled(next) &&
      config.TryGetCurrentSetting(duckdb::Identifier{s3::kUrlParameters},
                                  current) &&
      Disabled(current)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                    ERR_MSG(s3::kUrlParameters,
                            " cannot be changed after being explicitly "
                            "disabled"));
  }
}

void AtLeastOne(const duckdb::Value& value, const char* setting) {
  if (value.IsNull() || value.GetValue<uint64_t>() == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(setting, " must be at least 1"));
  }
}

void SetFromEnvironment(duckdb::DBConfig& config, const char* setting,
                        const char* variable) {
  const char* value = std::getenv(variable);
  if (!value) {
    return;
  }
  const auto lower = absl::AsciiStrToLower(value);
  if (lower == "true" || lower == "false") {
    config.SetOption(duckdb::Identifier{setting},
                     duckdb::Value::BOOLEAN(lower == "true"));
  } else {
    config.SetOption(duckdb::Identifier{setting}, duckdb::Value{value});
  }
}

}  // namespace

http::Options HttpOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                          duckdb::FileOpenerInfo& info,
                          std::span<const char* const> secret_types) {
  auto options = http::ReadOptions(opener, &info);
  if (!opener) {
    return options;
  }
  if (!Setting(opener, "httpfs_connection_caching", true)) {
    options.keep_alive = false;
  }
  if (secret_types.empty()) {
    return options;
  }
  duckdb::KeyValueSecretReader reader{
    *opener, &info, const_cast<const char**>(secret_types.data()),
    secret_types.size()};
  duckdb::Value value;
  if (reader.TryGetSecretKey(duckdb::Identifier{"http_proxy"}, value) &&
      !value.IsNull()) {
    if (auto proxy = value.ToString(); !proxy.empty()) {
      http::ParseProxy(proxy, options.proxy);
    }
  }
  if (reader.TryGetSecretKey(duckdb::Identifier{"verify_ssl"}, value) &&
      !value.IsNull()) {
    options.verify = value.GetValue<bool>();
  }
  reader.TryGetSecretKey(duckdb::Identifier{"http_proxy_username"},
                         options.proxy.username);
  reader.TryGetSecretKey(duckdb::Identifier{"http_proxy_password"},
                         options.proxy.password);
  reader.TryGetSecretKey(duckdb::Identifier{"bearer_token"},
                         options.bearer_token);
  if (reader.TryGetSecretKey(duckdb::Identifier{"extra_http_headers"}, value)) {
    MergeHeaders(value, options);
  }
  return options;
}

void ApplyEnvironment(duckdb::DBConfig& config) {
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
  if (parameter.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("NULL is not a valid option for extra_http_headers"));
  }
  irs::http::Options options;
  irs::httpfs::MergeHeaders(parameter, options);
}

void CaCertFileSetting::OnSet(SettingCallbackInfo& info, Value& parameter) {
  if (parameter.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("NULL is not a valid option for ca_cert_file"));
  }
  const auto& value = StringValue::Get(parameter);
  if (value.empty()) {
    return;
  }
  LocalFileSystem fs;
  if (!info.context) {
    parameter = Value{fs.CanonicalizePath(value, nullptr)};
    return;
  }
  ClientContextFileOpener opener{*info.context};
  parameter = Value{fs.CanonicalizePath(value, &opener)};
}

void S3UrlStyleSetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  if (parameter.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("s3_url_style must be 'vhost', 'virtual', 'path' or an empty "
              "string, not NULL"));
  }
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
  irs::httpfs::AtLeastOne(parameter, "s3_list_concurrency");
}

Value S3UploaderPartsInFlightSetting::GetDefault() {
  return Value::UBIGINT(irs::httpfs::kPartsInFlight);
}

void S3UploaderPartsInFlightSetting::OnSet(SettingCallbackInfo&,
                                           Value& parameter) {
  irs::httpfs::AtLeastOne(parameter, "s3_uploader_parts_in_flight");
}

void S3EnableDeprecatedUrlParametersSetting::OnSet(SettingCallbackInfo& info,
                                                   Value& parameter) {
  irs::httpfs::ChangeUrlParameters(
    info.config, info.is_reset ? Value{LogicalType::BOOLEAN} : parameter);
}

}  // namespace duckdb
