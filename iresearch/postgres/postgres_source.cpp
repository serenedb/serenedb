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

#include "iresearch/postgres/postgres_source.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cstdlib>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/main/setting_info.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <span>
#include <string_view>
#include <utility>

#include "catalog/register_sources.h"
#include "iresearch/postgres/postgres_dialect.hpp"
#include "iresearch/postgres/postgres_hstore.hpp"
#include "iresearch/postgres/postgres_session.hpp"

namespace sdb::remote {
namespace {

constexpr int kCopyFromQuery = 9;
constexpr int kExportedSnapshots = 10;

constexpr std::string_view kUri = "uri";
constexpr std::string_view kToken = "oauth_token";
constexpr std::string_view kSchema = "schema";
constexpr std::string_view kIsolation = "isolation_level";
constexpr std::string_view kTextProtocol = "use_text_protocol";
constexpr std::string_view kBinaryCopy = "use_binary_copy";
constexpr std::string_view kStandard =
  "use_information_schema_introspection";
constexpr std::string_view kRemote = "remote";
constexpr std::string_view kMaxConnections = "max_connections";
constexpr std::string_view kIdleTimeout = "idle_timeout";
constexpr std::string_view kMaxLifetime = "max_lifetime";

std::vector<catalog::SourceOption> MakeOptions() {
  std::vector<catalog::SourceOption> options;
  const auto add = [&](catalog::SourceOption option) {
    options.push_back(std::move(option));
  };
  const auto connection = [&](std::string_view name, bool any_owner,
                              std::string_view alias = {}) {
    add({
      .name = name,
      .alias = alias,
      .type = duckdb::LogicalType::VARCHAR,
      .any_owner = any_owner,
      .in_secret = true,
    });
  };
  const auto hidden = [&](std::string_view name, bool any_owner) {
    connection(name, any_owner);
    options.back().password = true;
  };
  const auto own = [&](std::string_view name, duckdb::LogicalType type) {
    add({.name = name, .type = std::move(type), .any_owner = true});
  };
  connection("host", true, "hostname");
  connection("hostaddr", true);
  connection("port", true);
  connection("dbname", true, "database");
  connection("user", true, "username");
  hidden("password", true);
  for (const auto name :
       {"connect_timeout", "client_encoding", "options", "application_name",
        "keepalives", "keepalives_idle", "keepalives_interval",
        "keepalives_count", "tcp_user_timeout", "sslmode", "sslnegotiation",
        "sslcompression", "sslsni", "ssl_min_protocol_version",
        "ssl_max_protocol_version", "min_protocol_version",
        "max_protocol_version", "target_session_attrs", "load_balance_hosts",
        "channel_binding"}) {
    connection(name, true);
  }
  connection("require_auth", false);
  options.back().forced = "password,md5,scram-sha-256";
  for (const auto name :
       {"passfile", "fallback_application_name", "replication", "gssencmode",
        "requiressl", "sslcert", "sslkey", "sslkeylogfile", "sslcertmode",
        "sslrootcert", "sslcrl", "sslcrldir", "requirepeer", "krbsrvname",
        "gsslib", "gssdelegation", "service", "oauth_issuer",
        "oauth_client_id", "oauth_scope"}) {
    connection(name, false);
  }
  for (const auto name : {std::string_view{"sslpassword"},
                          std::string_view{"scram_client_key"},
                          std::string_view{"scram_server_key"},
                          std::string_view{"oauth_client_secret"}, kToken,
                          kUri}) {
    hidden(name, false);
  }
  own(kSchema, duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR));
  own(kIsolation, duckdb::LogicalType::VARCHAR);
  own(kTextProtocol, duckdb::LogicalType::VARCHAR);
  own(kBinaryCopy, duckdb::LogicalType::BOOLEAN);
  own(kStandard, duckdb::LogicalType::BOOLEAN);
  own(kRemote, duckdb::LogicalType::BOOLEAN);
  own(kMaxConnections, duckdb::LogicalType::UBIGINT);
  own(kIdleTimeout, duckdb::LogicalType::INTERVAL);
  own(kMaxLifetime, duckdb::LogicalType::INTERVAL);
  return options;
}

std::span<const catalog::SourceOption> PostgresOptions() {
  static const auto kOptions = MakeOptions();
  return kOptions;
}

[[noreturn]] void ThrowInvalid(std::string_view option, std::string_view value,
                               std::string_view valid) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for option \"", option, "\": \"", value, "\""),
    ERR_HINT("Valid values are ", valid, "."));
}

PostgresIsolation IsolationOf(std::string_view value) {
  if (absl::EqualsIgnoreCase(value, "read committed")) {
    return PostgresIsolation::ReadCommitted;
  }
  if (absl::EqualsIgnoreCase(value, "repeatable read")) {
    return PostgresIsolation::RepeatableRead;
  }
  if (absl::EqualsIgnoreCase(value, "serializable")) {
    return PostgresIsolation::Serializable;
  }
  ThrowInvalid(kIsolation, value,
               "\"read committed\", \"repeatable read\", \"serializable\"");
}

std::optional<bool> TextProtocolOf(const duckdb::Value& value) {
  const std::string_view text = duckdb::StringValue::Get(value);
  if (absl::EqualsIgnoreCase(text, "auto")) {
    return std::nullopt;
  }
  const auto flag = value.DefaultTryCastAs(duckdb::LogicalType::BOOLEAN);
  if (!flag) {
    ThrowInvalid(kTextProtocol, text, "\"true\", \"false\", \"auto\"");
  }
  return duckdb::BooleanValue::Get(*flag);
}

absl::Duration DurationOf(const duckdb::Value& value) {
  const auto duration = absl::Microseconds(
    duckdb::Interval::GetMicro(value.GetValue<duckdb::interval_t>()));
  return duration > absl::ZeroDuration() ? duration : absl::InfiniteDuration();
}

std::vector<std::string> SchemasOf(const duckdb::Value& value) {
  std::vector<std::string> schemas;
  for (const auto& schema : duckdb::ListValue::GetChildren(value)) {
    if (schema.IsNull() || duckdb::StringValue::Get(schema).empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("option \"", kSchema,
                              "\" must name schemas that are not empty"));
    }
    schemas.push_back(duckdb::StringValue::Get(schema));
  }
  return schemas;
}

std::optional<catalog::RemotePath> DefaultSchema(
  const catalog::Options& options) {
  const auto it = options.find(kSchema);
  if (it == options.end()) {
    return catalog::RemotePath{"public"};
  }
  const auto& schemas = duckdb::ListValue::GetChildren(it->second);
  return schemas.empty() ? catalog::RemotePath{"public"}
                         : catalog::RemotePath{schemas.front().ToString()};
}

catalog::Options ParseAttached(std::string_view attached) {
  catalog::Options options;
  for (auto& [name, value] : irs::pg::ConnInfoValues(attached)) {
    options.insert_or_assign(std::move(name), duckdb::Value{std::move(value)});
  }
  return options;
}

std::shared_ptr<catalog::Source> MakeSource(const catalog::Options& options,
                                            bool restricted) {
  return std::make_shared<PostgresSource>(options, restricted);
}

}  // namespace

PostgresSettings::PostgresSettings(const catalog::Options& options,
                                   bool restricted) {
  absl::btree_map<std::string, std::string, std::less<>> connection;
  if (const auto uri = options.find(kUri); uri != options.end()) {
    for (auto& [name, value] :
         irs::pg::ConnInfoValues(uri->second.ToString())) {
      connection.insert_or_assign(std::move(name), std::move(value));
    }
  }
  for (const auto& option : PostgresOptions()) {
    const auto it = options.find(option.name);
    if (it == options.end()) {
      continue;
    }
    const auto& value = it->second;
    if (option.name == kToken) {
      token = value.ToString();
    } else if (option.name == kSchema) {
      schemas = SchemasOf(value);
    } else if (option.name == kIsolation) {
      isolation = IsolationOf(value.ToString());
    } else if (option.name == kTextProtocol) {
      text_protocol = TextProtocolOf(value);
    } else if (option.name == kBinaryCopy) {
      binary_copy = duckdb::BooleanValue::Get(value);
    } else if (option.name == kStandard) {
      information_schema = duckdb::BooleanValue::Get(value);
    } else if (option.name == kRemote) {
      remote = duckdb::BooleanValue::Get(value);
    } else if (option.name == kMaxConnections) {
      limits.max_connections = duckdb::UBigIntValue::Get(value);
    } else if (option.name == kIdleTimeout) {
      limits.idle_timeout = DurationOf(value);
    } else if (option.name == kMaxLifetime) {
      limits.max_lifetime = DurationOf(value);
    } else if (option.name != kUri) {
      connection.insert_or_assign(std::string{option.name}, value.ToString());
    }
  }
  std::string text;
  for (const auto& [name, value] : connection) {
    absl::StrAppend(&text, name, "=");
    AppendQuoted(text, value, '\'', Escape::Backslash);
    absl::StrAppend(&text, " ");
  }
  info = irs::pg::ParseConnInfo(text, !restricted);
  if (token.empty() && !restricted) {
    if (const char* environment = std::getenv("PGOAUTHTOKEN")) {
      token = environment;
    }
  }
}

PostgresSource::PostgresSource(const catalog::Options& options, bool restricted)
  : _settings{options, restricted},
    _pool{std::make_shared<PostgresPool>(_settings.limits)} {}

void PostgresSource::Connect(catalog::RemoteCall& call) {
  Take(call.session, call.server);
}

std::unique_ptr<catalog::RemoteSession> PostgresSource::Begin(
  catalog::RemoteCall& call, bool read_only) {
  if (Version() == 0) {
    Connect(call);
  }
  return BeginPostgres(*this, read_only);
}

bool PostgresSource::UsesText() const noexcept {
  const auto version = Version();
  return _settings.text_protocol.value_or(version != 0 &&
                                          version < kCopyFromQuery);
}

bool PostgresSource::SharesSnapshots() const noexcept {
  return !UsesText() && !_settings.information_schema &&
         _settings.isolation != PostgresIsolation::Serializable &&
         Version() >= kExportedSnapshots;
}

bool PostgresSource::IsNear() const noexcept {
  return _settings.remote ? !*_settings.remote
                          : _near.load(std::memory_order_relaxed);
}

std::unique_ptr<PostgresConnection> PostgresSource::Open(
  duckdb::ClientContext& context, const catalog::Object& server) {
  auto connection = std::make_unique<PostgresConnection>(
    context, server, _settings.info, _settings.token);
  const auto& wire = connection->Wire();
  const std::string_view address = wire.PeerAddress();
  _version.store(wire.ServerVersion(), std::memory_order_relaxed);
  _near.store(address.empty() || address.starts_with("127.") ||
                address == "::1",
              std::memory_order_relaxed);
  return connection;
}

PostgresPool::Lease PostgresSource::Take(duckdb::ClientContext& context,
                                         const catalog::Object& server) {
  auto lease = _pool->Take([&] { return Open(context, server); });
  lease->Enter(context, server);
  return lease;
}

PostgresPool::Lease PostgresSource::TryTake(duckdb::ClientContext& context,
                                            const catalog::Object& server) {
  auto lease = _pool->TryTake([&] { return Open(context, server); });
  if (lease) {
    lease->Enter(context, server);
  }
  return lease;
}

}  // namespace sdb::remote
namespace duckdb {

void PgNullByteReplacementSetting::OnSet(SettingCallbackInfo&,
                                         Value& parameter) {
  if (!parameter.IsNull() &&
      absl::StrContains(StringValue::Get(parameter), '\0')) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("NULL byte replacement string cannot contain NULL values"));
  }
}

void RegisterPostgresScanner(BuiltinFunctions& loader) {
  sdb::catalog::AddSource(loader,
                          {
                            .name = "postgres",
                            .secret_type = "postgres",
                            .options = sdb::remote::PostgresOptions(),
                            .default_namespace = sdb::remote::DefaultSchema,
                            .parse = sdb::remote::ParseAttached,
                            .make = sdb::remote::MakeSource,
                            .dialect = &sdb::remote::kPostgresDialect,
                            .commit = sdb::catalog::CommitKind::Transaction,
                            .on_conflict = true,
                          });
  RegisterHstoreFunctions(loader);
}

}  // namespace duckdb
