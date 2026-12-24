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

#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <iresearch/common/build_info/build_info.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/logging/log_manager.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/runtime/runtime.hpp>

#include "iresearch/utils/containers/reserve.hpp"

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
    throw duckdb::InvalidInputException(absl::StrCat(
      "Failed to parse http_proxy '", value, "' into a host and port"));
  }
  proxy.port = static_cast<uint16_t>(port);
}

Options ReadOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                    duckdb::optional_ptr<duckdb::FileOpenerInfo> info) {
  Options options;
  if (!opener) {
    return options;
  }
  auto read = [&](const char* name, auto& value) {
    return static_cast<bool>(
      duckdb::FileOpener::TryGetCurrentSetting(opener, name, value, info));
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
  duckdb::Value headers;
  if (duckdb::FileOpener::TryGetCurrentSetting(opener, "extra_http_headers",
                                               headers) &&
      !headers.IsNull()) {
    if (headers.type().id() != duckdb::LogicalTypeId::MAP) {
      throw duckdb::InvalidInputException(absl::StrCat(
        "extra_http_headers must be a MAP(VARCHAR, VARCHAR), got \"",
        headers.type().ToString(), "\""));
    }
    irs::containers::ReserveMore(options.extra_headers,
                                 duckdb::MapValue::GetChildren(headers).size());
    for (const auto& child : duckdb::MapValue::GetChildren(headers)) {
      const auto& pair = duckdb::StructValue::GetChildren(child);
      if (pair[1].IsNull()) {
        throw duckdb::InvalidInputException(
          absl::StrCat("extra_http_headers value for \"",
                       pair[0].GetValue<std::string>(), "\" must not be NULL"));
      }
      options.extra_headers.emplace_back(pair[0].GetValue<std::string>(),
                                         pair[1].GetValue<std::string>());
    }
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
