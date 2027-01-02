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

#include "server/network/http/client_settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <chrono>
#include <span>
#include <string>
#include <utility>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/parse_number.hpp"
#include "iresearch/utils/string/url.hpp"
#include "iresearch/utils/system/build_info.hpp"
#include "iresearch/utils/system/timeout.hpp"

namespace irs::http {

void ParseProxy(std::string_view value, Proxy& proxy) {
  if (absl::StartsWithIgnoreCase(value, "http://")) {
    value.remove_prefix(7);
  }
  const auto host = url::SplitHost(url::WithoutSlashes(value));
  const auto port = !host || host->IsBareIpv6() ? std::nullopt
                    : host->port                ? ParsePort(*host->port)
                                                : std::optional<uint16_t>{80};
  if (!port) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to parse http_proxy '", value, "' into a host and port"));
  }
  proxy.host = host->name;
  proxy.port = *port;
}

void MergeHeaders(const duckdb::Value& headers,
                  std::vector<std::pair<std::string, std::string>>& into) {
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
  irs::containers::ReserveMore(into, entries.size());
  const auto known = std::span{into};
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
      into.emplace_back(std::move(name), std::move(value));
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
    if (!opener->TryGetCurrentSetting(name, setting) || setting.IsNull()) {
      return false;
    }
    value = setting.GetValue<T>();
    return true;
  };
  const auto read_time = [&](const char* name, absl::Duration unit,
                             std::chrono::milliseconds& value) {
    if (double count = 0; read(name, count)) {
      value = BoundedTimeout<std::chrono::milliseconds>(unit * count);
    }
  };
  read_time("http_timeout", absl::Seconds(1), options.timeout);
  read_time("http_connect_timeout_ms", absl::Milliseconds(1),
            options.connect_timeout);
  read_time("http_retry_wait_ms", absl::Milliseconds(1), options.retry_wait);
  if (uint64_t retries = 0; read("http_retries", retries)) {
    options.retries = static_cast<uint32_t>(retries);
  }
  read("http_retry_backoff", options.retry_backoff);
  read("http_keep_alive", options.keep_alive);
  read("enable_server_cert_verification", options.verify);
  read("ca_cert_file", options.ca_file);
  read("http_proxy_username", options.proxy.username);
  read("http_proxy_password", options.proxy.password);
  if (duckdb::Value headers;
      opener->TryGetCurrentSetting("extra_http_headers", headers)) {
    MergeHeaders(headers, options.extra_headers);
  }
  if (std::string proxy; read("http_proxy", proxy) && !proxy.empty()) {
    ParseProxy(proxy, options.proxy);
  }
  if (auto* runtime = Runtime::Find()) {
    options.user_agent =
      absl::StrCat(runtime->Config().UserAgent(), " ", build::Commit());
  }
  options.logger = duckdb::Logger::Of(opener);
  return options;
}

}  // namespace irs::http
