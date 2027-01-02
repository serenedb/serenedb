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

#include "server/remote/source.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/string/url.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/network/pg/conninfo.hpp"
#include "server/remote/clickhouse/connection.hpp"
#include "server/remote/clickhouse/dialect.hpp"
#include "server/remote/clickhouse/session.hpp"
#include "server/remote/register.hpp"

namespace sdb::remote {
namespace {

class ClickHouseSource final : public catalog::Source {
 public:
  explicit ClickHouseSource(const catalog::Options& options)
    : _settings{options} {}

  void Connect(catalog::RemoteCall& call) final {
    ClickHouseExecute({call.session, call.server, _settings},
                      {.op = "connecting", .sql = "SELECT version()"});
  }

  std::unique_ptr<catalog::RemoteSession> Begin(catalog::RemoteCall&,
                                                bool) final {
    return BeginClickHouse(_settings);
  }

 private:
  const ClickHouseSettings _settings;
};

std::span<const catalog::SourceOption> ClickHouseOptions() {
  static const catalog::SourceOption kOptions[] = {
    {
      .name = "host",
      .alias = "hostname",
      .type = duckdb::LogicalType::VARCHAR,
      .in_secret = true,
    },
    {
      .name = "port",
      .type = duckdb::LogicalType::USMALLINT,
      .in_secret = true,
    },
    {
      .name = "user",
      .alias = "username",
      .type = duckdb::LogicalType::VARCHAR,
      .in_secret = true,
    },
    {
      .name = "password",
      .alias = "passwd",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .in_secret = true,
    },
    {
      .name = "database",
      .alias = "dbname",
      .type = duckdb::LogicalType::VARCHAR,
      .in_secret = true,
    },
    {
      .name = "secure",
      .alias = "ssl",
      .type = duckdb::LogicalType::BOOLEAN,
      .in_secret = true,
    },
    {
      .name = "compression",
      .type = duckdb::LogicalType::VARCHAR,
      .in_secret = true,
    },
    {
      .name = "uri",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .in_secret = true,
    },
    {.name = "binary_as_blob", .type = duckdb::LogicalType::BOOLEAN},
  };
  return kOptions;
}

bool IsUri(std::string_view text) noexcept {
  const auto scheme = text.find("://");
  return scheme != std::string_view::npos && scheme < text.find('=') &&
         scheme < text.find_first_of(" \t\n");
}

catalog::Options ParseUri(std::string_view uri) {
  catalog::Options options;
  const auto set = [&](std::string_view name, std::string_view value) {
    options.insert_or_assign(
      name, duckdb::Value{duckdb::StringUtil::URLDecode(value)});
  };
  const auto parts = irs::url::Split(uri);
  options.insert_or_assign(
    "secure", duckdb::Value::BOOLEAN(
                absl::EqualsIgnoreCase(parts.scheme, "clickhouses") ||
                absl::EqualsIgnoreCase(parts.scheme, "https")));
  if (parts.user_info) {
    const auto colon = parts.user_info->find(':');
    set("user", parts.user_info->substr(0, colon));
    if (colon != std::string_view::npos) {
      set("password", parts.user_info->substr(colon + 1));
    }
  }
  const auto host = irs::url::SplitHost(parts.authority);
  if (!host || host->IsBareIpv6()) {
    set("host", parts.authority);
  } else {
    set("host", host->name);
    if (host->port) {
      set("port", *host->port);
    }
  }
  if (const auto path = parts.Path(); path.size() > 1) {
    set("database", path.substr(1));
  }
  irs::url::ForEachParameter(
    parts.Query(),
    [&](std::string_view name, std::optional<std::string_view> value) {
      set(name, value.value_or(""));
    });
  return options;
}

catalog::Options ParseAttached(std::string_view text) {
  if (IsUri(text)) {
    return ParseUri(text);
  }
  catalog::Options options;
  irs::pg::ParseKeywordValues(
    text, [&](std::string_view name, std::string value) {
      options.insert_or_assign(name, duckdb::Value{std::move(value)});
    });
  return options;
}

std::optional<catalog::RemotePath> DefaultDatabase(
  const catalog::Options& options) {
  const auto it = options.find("database");
  return catalog::RemotePath{it == options.end() ? "default"
                                                 : it->second.ToString()};
}

std::shared_ptr<catalog::Source> MakeSource(const catalog::Options& options,
                                            bool) {
  return std::make_shared<ClickHouseSource>(options);
}

}  // namespace
}  // namespace sdb::remote
namespace duckdb {

void RegisterClickhouseScanner(BuiltinFunctions& loader) {
  sdb::catalog::AddSource(loader,
                          {
                            .name = "clickhouse",
                            .secret_type = "clickhouse",
                            .options = sdb::remote::ClickHouseOptions(),
                            .default_namespace = sdb::remote::DefaultDatabase,
                            .parse = sdb::remote::ParseAttached,
                            .make = sdb::remote::MakeSource,
                            .dialect = &sdb::remote::kClickHouseDialect,
                          });
}

}  // namespace duckdb
