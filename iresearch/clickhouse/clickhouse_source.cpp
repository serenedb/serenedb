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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <iresearch/clickhouse/clickhouse_connection.hpp>
#include <iresearch/clickhouse/clickhouse_dialect.hpp>
#include <iresearch/clickhouse/clickhouse_session.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "catalog/register_sources.h"
#include "catalog/source.h"

namespace sdb::remote {
namespace {

class ClickHouseSource final : public catalog::Source {
 public:
  explicit ClickHouseSource(const catalog::Options& options)
    : _settings{std::make_shared<const ClickHouseSettings>(options)} {}

  void Connect(catalog::RemoteCall& call) final {
    ClickHouseExecute({call.session, call.server, _settings},
                      {.op = "connecting", .sql = "SELECT version()"});
  }

  std::unique_ptr<catalog::RemoteSession> Begin(catalog::RemoteCall&,
                                                bool) final {
    return std::make_unique<ClickHouseSession>(_settings);
  }

 private:
  const std::shared_ptr<const ClickHouseSettings> _settings;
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

void Set(catalog::Options& options, std::string_view name, std::string value) {
  options.insert_or_assign(absl::AsciiStrToLower(name),
                           duckdb::Value{std::move(value)});
}

bool IsUri(std::string_view text) noexcept {
  const auto scheme = text.find("://");
  return scheme != std::string_view::npos && scheme < text.find('=') &&
         scheme < text.find_first_of(" \t\n");
}

catalog::Options ParseUri(std::string_view uri) {
  catalog::Options options;
  const auto set = [&](std::string_view name, std::string_view value) {
    Set(options, name, duckdb::StringUtil::URLDecode(value));
  };
  const auto scheme_end = uri.find("://");
  const auto scheme = absl::AsciiStrToLower(uri.substr(0, scheme_end));
  options.insert_or_assign("secure",
                           duckdb::Value::BOOLEAN(scheme == "clickhouses" ||
                                                  scheme == "https"));
  auto place = uri.substr(scheme_end + 3);
  std::string_view tail;
  if (const auto end = place.find_first_of("/?");
      end != std::string_view::npos) {
    tail = place.substr(end);
    place = place.substr(0, end);
  }
  if (const auto at = place.rfind('@'); at != std::string_view::npos) {
    const auto login = place.substr(0, at);
    place.remove_prefix(at + 1);
    const auto colon = login.find(':');
    set("user", login.substr(0, colon));
    if (colon != std::string_view::npos) {
      set("password", login.substr(colon + 1));
    }
  }
  if (const auto close = place.find(']');
      place.starts_with('[') && close != std::string_view::npos) {
    set("host", place.substr(1, close - 1));
    place.remove_prefix(close + 1);
    if (place.starts_with(':')) {
      set("port", place.substr(1));
    }
  } else if (absl::c_count(place, ':') == 1) {
    const auto colon = place.find(':');
    set("host", place.substr(0, colon));
    set("port", place.substr(colon + 1));
  } else {
    set("host", place);
  }
  const auto query = tail.find('?');
  if (const auto path = tail.substr(0, query); path.size() > 1) {
    set("database", path.substr(1));
  }
  if (query != std::string_view::npos) {
    for (const std::string_view pair :
         absl::StrSplit(tail.substr(query + 1), '&', absl::SkipEmpty())) {
      const auto equal = pair.find('=');
      set(pair.substr(0, equal), equal == std::string_view::npos
                                   ? std::string_view{}
                                   : pair.substr(equal + 1));
    }
  }
  return options;
}

[[noreturn]] void ThrowSyntax(std::string_view reason) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("invalid ClickHouse connection string: ", reason));
}

catalog::Options ParseAttached(std::string_view text) {
  if (IsUri(text)) {
    return ParseUri(text);
  }
  catalog::Options options;
  for (;;) {
    text = absl::StripLeadingAsciiWhitespace(text);
    if (text.empty()) {
      return options;
    }
    const auto name = text.substr(0, text.find_first_of("= \t\n\r\f\v"));
    text.remove_prefix(name.size());
    if (!text.starts_with('=')) {
      ThrowSyntax(absl::StrCat("missing \"=\" after \"", name, "\""));
    }
    text.remove_prefix(1);
    std::string value;
    if (text.starts_with('\'')) {
      size_t i = 1;
      for (; i < text.size() && text[i] != '\''; ++i) {
        i += text[i] == '\\' && i + 1 < text.size() ? 1 : 0;
        value += text[i];
      }
      if (i >= text.size()) {
        ThrowSyntax(
          absl::StrCat("unterminated quoted value for \"", name, "\""));
      }
      text.remove_prefix(i + 1);
    } else {
      value = text.substr(0, text.find_first_of(" \t\n\r\f\v"));
      text.remove_prefix(value.size());
    }
    Set(options, name, std::move(value));
  }
}

catalog::Options WithUri(const catalog::Options& options) {
  const auto uri = options.find("uri");
  if (uri == options.end()) {
    return options;
  }
  const auto& kind = *catalog::FindSourceKind("clickhouse");
  catalog::Options settings;
  for (auto& [name, value] : ParseAttached(uri->second.ToString())) {
    const auto* option = catalog::FindSourceOption(kind, name);
    auto converted =
      option ? value.DefaultTryCastAs(option->type) : std::nullopt;
    if (!converted) {
      ThrowSyntax(absl::StrCat("invalid option \"", name, "\""));
    }
    settings.insert_or_assign(std::string{option->name},
                              std::move(*converted));
  }
  for (const auto& [name, value] : options) {
    settings.insert_or_assign(name, value);
  }
  return settings;
}

std::optional<catalog::RemotePath> DefaultDatabase(
  const catalog::Options& options) {
  const auto it = options.find("database");
  return catalog::RemotePath{it == options.end() ? "default"
                                                 : it->second.ToString()};
}

std::shared_ptr<catalog::Source> MakeSource(const catalog::Options& options,
                                            bool) {
  return std::make_shared<ClickHouseSource>(WithUri(options));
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
