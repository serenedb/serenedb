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

#include "iresearch/http/settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <chrono>
#include <iresearch/common/build_info/build_info.hpp>
#include <iresearch/logging/log_manager.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <span>
#include <string>
#include <utility>

namespace irs::http {

void ParseProxy(std::string_view value, Proxy& proxy) {
  if (absl::StartsWithIgnoreCase(value, "http://")) {
    value.remove_prefix(7);
  }
  const auto colon = value.find(':');
  proxy.host = std::string{value.substr(0, colon)};
  proxy.port = 80;
  if (colon == std::string_view::npos) {
    return;
  }
  uint32_t port = 0;
  if (value.find(':', colon + 1) != std::string_view::npos ||
      !absl::SimpleAtoi(value.substr(colon + 1), &port) || port == 0 ||
      port > 65535) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to parse http_proxy '", value,
                            "' into a host and port"));
  }
  proxy.port = static_cast<uint16_t>(port);
}

void MergeHeaders(const duckdb::Value& headers, Options& options) {
  if (headers.IsNull()) {
    return;
  }
  if (headers.type().id() != duckdb::LogicalTypeId::MAP) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("extra_http_headers must be a MAP(VARCHAR, VARCHAR), got \"",
              headers.type().ToString(), "\""));
  }
  const auto& entries = duckdb::MapValue::GetChildren(headers);
  irs::containers::ReserveMore(options.extra_headers, entries.size());
  const auto known = std::span{options.extra_headers};
  for (const auto& entry : entries) {
    const auto& pair = duckdb::StructValue::GetChildren(entry);
    auto name = pair[0].GetValue<std::string>();
    if (pair[1].IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("extra_http_headers value for \"", name,
                              "\" must not be NULL"));
    }
    auto value = pair[1].GetValue<std::string>();
    const auto it = absl::c_find_if(known, [&](const auto& header) {
      return absl::EqualsIgnoreCase(header.first, name);
    });
    if (it != known.end()) {
      it->second = std::move(value);
    } else {
      options.extra_headers.emplace_back(std::move(name), std::move(value));
    }
  }
}

Options ReadOptions(duckdb::optional_ptr<duckdb::FileOpener> opener) {
  Options options;
  if (!opener) {
    return options;
  }
  const auto read = [&]<typename T>(const char* name, T& value) {
    duckdb::Value setting;
    if (!opener->TryGetCurrentSetting(name, setting)) {
      return false;
    }
    value = setting.GetValue<T>();
    return true;
  };
  if (uint64_t seconds = 0; read("http_timeout", seconds)) {
    options.timeout = std::chrono::seconds{seconds};
  }
  if (uint64_t milliseconds = 0;
      read("http_connect_timeout_ms", milliseconds)) {
    options.connect_timeout = std::chrono::milliseconds{milliseconds};
  }
  if (uint64_t retries = 0; read("http_retries", retries)) {
    options.retries = static_cast<uint32_t>(retries);
  }
  if (uint64_t milliseconds = 0; read("http_retry_wait_ms", milliseconds)) {
    options.retry_wait = std::chrono::milliseconds{milliseconds};
  }
  read("http_retry_backoff", options.retry_backoff);
  read("http_keep_alive", options.keep_alive);
  read("enable_curl_server_cert_verification", options.verify);
  read("ca_cert_file", options.ca_file);
  read("http_proxy_username", options.proxy.username);
  read("http_proxy_password", options.proxy.password);
  if (duckdb::Value headers;
      opener->TryGetCurrentSetting("extra_http_headers", headers)) {
    MergeHeaders(headers, options);
  }
  if (auto* runtime = Runtime::Find()) {
    if (const auto& proxy = runtime->Config().options.http_proxy;
        !proxy.empty()) {
      ParseProxy(proxy, options.proxy);
    }
    options.user_agent =
      absl::StrCat(runtime->Config().UserAgent(), " ", build::Commit());
    options.logger = runtime->Logs().GlobalLoggerReference();
  }
  if (auto context = duckdb::FileOpener::TryGetClientContext(opener)) {
    options.logger = context->logger;
  }
  return options;
}

}  // namespace irs::http
