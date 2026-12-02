////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <cmath>
#include <duckdb/common/assert.hpp>
#include <duckdb/common/case_insensitive_map.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/types/interval.hpp>
#include <duckdb/common/types/string.hpp>
#include <duckdb/common/types/time.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <duckdb/storage/storage_info.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/search/detail/pattern_cache.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/serializer.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <iterator>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <string>
#include <string_view>

#include "auth/role_closure.h"
#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/role.h"
#include "catalog/transaction.h"
#include "icu-helpers.hpp"
#include "iresearch/utils/log.hpp"
#include "jobs/scheduler.h"
#include "pg/connection_context.h"
#include "pg/types/xml.h"
#include "pg/version.h"
#include "query/config.h"
#include "query/config_variable_names.h"

namespace sdb {
namespace {

constexpr std::pair<std::string_view, double> kTimeUnits[] = {
  {"us", 0.001},  {"ms", 1},      {"s", 1000},
  {"min", 60000}, {"h", 3600000}, {"d", 86400000},
};

}  // namespace

int64_t ParseDurationMillis(std::string_view name, std::string_view text,
                            double unitless_ms) {
  const auto trimmed = absl::StripAsciiWhitespace(text);
  double number = 0;
  const auto [ptr, ec] = fast_float::from_chars(
    trimmed.data(), trimmed.data() + trimmed.size(), number);
  if (ec != std::errc{} || !std::isfinite(number)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"", name, "\": \"", text, "\""));
  }
  const auto unit = absl::StripLeadingAsciiWhitespace(
    trimmed.substr(static_cast<size_t>(ptr - trimmed.data())));
  double scale = unitless_ms;
  if (!unit.empty()) {
    const auto it = absl::c_find_if(
      kTimeUnits, [&](const std::pair<std::string_view, double>& time_unit) {
        return time_unit.first == unit;
      });
    if (it == std::end(kTimeUnits)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"", name, "\": \"", text, "\""),
        ERR_HINT("Valid units for this parameter are \"us\", "
                 "\"ms\", \"s\", \"min\", \"h\", and \"d\"."));
    }
    scale = it->second;
  }
  const auto ms = std::round(number * scale);
  if (ms < 0 || ms > std::numeric_limits<int32_t>::max()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(absl::StrFormat("%g", ms),
                            " ms is outside the valid range for parameter \"",
                            name, "\" (0 ms .. 2147483647 ms)"));
  }
  return static_cast<int64_t>(ms);
}

duckdb::Value GetGlobalSetting(const duckdb::DBConfig& config,
                               std::string_view name) {
  duckdb::optional_ptr<const duckdb::ConfigurationOption> option;
  const auto index =
    config.TryGetSettingIndex(duckdb::Identifier{name}, option);
  SDB_ASSERT(index.IsValid());
  duckdb::Value value;
  if (config.user_settings.TryGetSetting(index.GetIndex(), value)) {
    return value;
  }
  duckdb::ExtensionOption extension;
  const auto found = config.user_settings.TryGetExtensionOption(
    duckdb::Identifier{name}, extension);
  SDB_ASSERT(found);
  return extension.default_value;
}

namespace {

duckdb::Value GetSetting(duckdb::ClientContext& context,
                         std::string_view name) {
  duckdb::Value value;
  auto found = context.TryGetCurrentSetting(duckdb::Identifier{name}, value);
  SDB_ASSERT(found);
  SDB_ASSERT(!value.IsNull());
  return value;
}

}  // namespace

uint32_t GetIntSetting(duckdb::ClientContext& context, std::string_view name) {
  return GetSetting(context, name).GetValue<uint32_t>();
}

int64_t GetSignedIntSetting(duckdb::ClientContext& context,
                            std::string_view name) {
  return GetSetting(context, name).GetValue<int64_t>();
}

double GetDoubleSetting(duckdb::ClientContext& context, std::string_view name) {
  return GetSetting(context, name).GetValue<double>();
}

bool GetBoolSetting(duckdb::ClientContext& context, std::string_view name) {
  return GetSetting(context, name).GetValue<bool>();
}

uint32_t GetEnumSetting(duckdb::ClientContext& context, std::string_view name,
                        std::span<const std::string_view> options) {
  const auto v = GetSetting(context, name);
  const std::string_view value = duckdb::StringValue::Get(v);
  for (uint32_t i = 0; i != options.size(); ++i) {
    if (absl::EqualsIgnoreCase(value, options[i])) {
      return i;
    }
  }
  return static_cast<uint32_t>(options.size());
}

using duckdb::LogicalTypeId;

// Defined in network/pg/hba.cpp; declared here to drive the `hba` GUC without
// pulling in the heavy hba/session headers (resolved at link time). Applies the
// ruleset and returns a formatted "line N: <msg>" error string on a parse
// failure (leaving the live ruleset untouched), or nullopt on success.
namespace network::pg::hba {

std::optional<std::string> SetHbaFromTextString(std::string_view text);

}  // namespace network::pg::hba
namespace {

template<irs::utils::detail::FixedString Name>
void RejectZero(duckdb::ClientContext&, duckdb::SetScope,
                duckdb::Value& value) {
  if (value.GetValue<uint64_t>() == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"", std::string_view{Name},
              "\": \"", value.ToString(), "\""));
  }
}

void SegmentMemoryMax(duckdb::ClientContext& context, duckdb::SetScope scope,
                      duckdb::Value& value) {
  RejectZero<"segment_memory_max">(context, scope, value);
  if (value.GetValue<uint64_t>() > std::numeric_limits<uint32_t>::max()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"segment_memory_max\": \"",
              value.ToString(), "\": it must be below 4294967296"));
  }
}

constexpr uint64_t kMaxStackTraceTimeout = 10000;

void StackTraceTimeout(duckdb::ClientContext& context, duckdb::SetScope scope,
                       duckdb::Value& value) {
  RejectZero<"sdb_stack_trace_timeout">(context, scope, value);
  if (value.GetValue<uint64_t>() > kMaxStackTraceTimeout) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"sdb_stack_trace_timeout\": \"",
              value.ToString(), "\": it must be at most ",
              kMaxStackTraceTimeout));
  }
}

template<irs::utils::detail::FixedString Name>
void PositiveOrMinusOne(duckdb::ClientContext&, duckdb::SetScope,
                        duckdb::Value& value) {
  const auto n = value.GetValue<int32_t>();
  if (n == 0 || n < -1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"", std::string_view{Name},
              "\": \"", value.ToString(), "\""));
  }
}

template<typename E, irs::utils::detail::FixedString Name>
void OneOfEnum(duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
  const auto mode = value.ToString();
  if (magic_enum::enum_cast<E>(mode, magic_enum::case_insensitive)) {
    return;
  }
  constexpr auto kNames = magic_enum::enum_names<E>();
  std::string choices;
  for (size_t i = 0; i < kNames.size(); ++i) {
    absl::StrAppend(&choices,
                    i == 0                   ? ""
                    : i + 1 == kNames.size() ? " or "
                                             : ", ",
                    absl::AsciiStrToLower(kNames[i]));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for parameter \"", std::string_view{Name}, "\": \"",
            mode, "\" (", choices, ")"));
}

template<irs::utils::detail::FixedString Name>
void NoOverwrite(duckdb::ClientContext& ctx, duckdb::SetScope,
                 duckdb::Value& value) {
  constexpr std::string_view kName{Name};
  duckdb::Value current;
  if (!ctx.TryGetCurrentSetting(duckdb::Identifier{kName}, current)) {
    return;
  }
  bool equal = false;
  if (current.type().id() == duckdb::LogicalTypeId::VARCHAR &&
      value.type().id() == duckdb::LogicalTypeId::VARCHAR &&
      !current.IsNull() && !value.IsNull()) {
    equal = absl::EqualsIgnoreCase(current.ToString(), value.ToString());
  } else {
    equal = duckdb::Value::NotDistinctFrom(current, value);
  }
  if (equal) {
    return;
  }
  ConnectionContext::Get(ctx).AddNotice(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_WARNING),
    ERR_MSG(
      "parameter \"", kName,
      "\" is accepted for compatibility but is not enforced by serened")));
}

int64_t ParseStatementTimeout(std::string_view text) {
  return ParseDurationMillis("statement_timeout", text, 1);
}

uint64_t ParseMaxWalSize(const std::string& text) {
  uint64_t bytes = 0;
  try {
    bytes = duckdb::DBConfig::ParseMemoryLimit(text);
  } catch (const duckdb::Exception&) {
  }
  if (bytes == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter \"",
                            kMaxWalSizeSetting, "\": \"", text, "\""));
  }
  return bytes;
}

std::string FormatDuration(int64_t ms) {
  if (ms == 0) {
    return "0";
  }
  for (const auto& [unit, scale] : std::views::reverse(kTimeUnits)) {
    const auto factor = static_cast<int64_t>(scale);
    if (factor != 0 && ms % factor == 0) {
      return absl::StrCat(ms / factor, unit);
    }
  }
  return absl::StrCat(ms, "ms");
}

void SetStatementTimeout(duckdb::ClientContext& ctx, duckdb::SetScope scope,
                         duckdb::Value& value) {
  const auto ms = value.IsNull() ? 0 : ParseStatementTimeout(value.ToString());
  value = duckdb::Value{FormatDuration(ms)};
  duckdb::Settings::Set<duckdb::MaxExecutionTimeSetting>(
    ctx,
    scope == duckdb::SetScope::AUTOMATIC ? duckdb::SetScope::SESSION : scope,
    duckdb::Value::BIGINT(ms));
}

void ResetStatementTimeout(duckdb::ClientContext& ctx, duckdb::SetScope scope) {
  duckdb::Settings::Set<duckdb::MaxExecutionTimeSetting>(
    ctx,
    scope == duckdb::SetScope::AUTOMATIC ? duckdb::SetScope::SESSION : scope,
    duckdb::Value::BIGINT(0));
}

// PG's rule for a GUC whose effect reaches past the session that set it is
// PGC_SUSET: still readable by everyone, settable only by a superuser, 42501
// otherwise. Every developer knob that can damage or kill the backend is in
// that class -- zero_damaged_pages, ignore_checksum_failure,
// allow_system_table_mods, debug_discard_caches, wal_consistency_checking.
void RequireSuperuser(duckdb::ClientContext& ctx, std::string_view name,
                      std::string_view detail) {
  if (auth::ClosureFor(&ctx, ConnectionContext::Get(ctx).GetRoleId())
        ->is_superuser) {
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                  ERR_MSG("permission denied to set parameter \"", name, "\""),
                  ERR_DETAIL(detail));
}

void SetObjectCacheSize(duckdb::ClientContext& context,
                        const duckdb::Value& value) {
  RequireSuperuser(context, kObjectCacheSizeSetting,
                   "Only roles with the SUPERUSER attribute may change the "
                   "size of the server-wide object cache.");
  auto& cache = duckdb::DatabaseInstance::GetDatabase(context).GetObjectCache();
  if (const auto bytes = value.GetValue<uint64_t>(); bytes != 0) {
    cache.SetMaxMemory(bytes);
    return;
  }
  cache.SetAutomaticMaxMemory(
    duckdb::DBConfig::GetConfig(context).options.maximum_memory);
}

template<irs::utils::detail::FixedString Name, int64_t UnitlessMs>
void SetServerDuration(duckdb::ClientContext&, duckdb::SetScope,
                       duckdb::Value& value) {
  constexpr std::string_view kName{Name};
  value = duckdb::Value{FormatDuration(ParseDurationMillis(
    kName, value.ToString(), static_cast<double>(UnitlessMs)))};
}

void SetReplicationRole(duckdb::ClientContext& ctx, duckdb::SetScope,
                        duckdb::Value& value) {
  if (!auth::ClosureFor(&ctx, ConnectionContext::Get(ctx).GetRoleId())
         ->is_superuser) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG(
        "permission denied to set parameter \"session_replication_role\""));
  }
  const auto role = absl::AsciiStrToLower(value.ToString());
  if (role != "origin" && role != "replica" && role != "local") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter "
                            "\"session_replication_role\": \"",
                            value.ToString(), "\""),
                    ERR_HINT("Available values: origin, replica, local."));
  }
  value = duckdb::Value{role};
}

#ifdef SDB_FAULT_INJECTION
void RequireFaultSuperuser(duckdb::ClientContext& ctx) {
  RequireSuperuser(ctx, "sdb_faults",
                   "Only roles with the SUPERUSER attribute may arm failure "
                   "points: the registry is process-global, so a fault armed "
                   "by one session fires in all of them.");
}
#endif

const catalog::RoleCatalogEntry& RoleNamed(duckdb::ClientContext& ctx,
                                           std::string_view name) {
  auto& cluster = catalog::ClusterOf(ctx);
  auto entry =
    cluster.Set(duckdb::CatalogType::ROLE_ENTRY)
      .Get(cluster.GetCatalogTransaction(ctx), duckdb::Identifier{name});
  if (!entry) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("role \"", name, "\" does not exist"));
  }
  return entry->Cast<catalog::RoleCatalogEntry>();
}

void SetDefaultTablespace(duckdb::ClientContext& ctx, duckdb::SetScope,
                          duckdb::Value& value) {
  const auto name = value.ToString();
  if (name.empty()) {
    return;
  }
  auto& cluster = catalog::ClusterOf(ctx);
  if (!cluster.Set(duckdb::CatalogType::TABLESPACE_ENTRY)
         .Get(cluster.GetCatalogTransaction(ctx), duckdb::Identifier{name})) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter "
                            "\"default_tablespace\": \"",
                            name, "\""),
                    ERR_DETAIL("Tablespace \"", name, "\" does not exist."));
  }
}

void RefreshSuperuser(ConnectionContext& conn) {
  const bool superuser =
    auth::ClosureFor(&conn, conn.GetRoleId())->is_superuser;
  conn.SetSetting("is_superuser", superuser ? "on" : "off", false);
}

void ResetRoleCallback(duckdb::ClientContext& ctx, duckdb::SetScope) {
  auto& conn = ConnectionContext::Get(ctx);
  conn.SetEffectiveRole(conn.GetSessionRoleId());
  RefreshSuperuser(conn);
}

void SetRoleCallback(duckdb::ClientContext& ctx, duckdb::SetScope scope,
                     duckdb::Value& value) {
  const auto name = value.ToString();
  if (name.empty() || absl::EqualsIgnoreCase(name, "none")) {
    ResetRoleCallback(ctx, scope);
    value = duckdb::Value{"none"};
    return;
  }
  auto& conn = ConnectionContext::Get(ctx);
  const auto& role = RoleNamed(ctx, name);
  const auto session_role = conn.GetSessionRoleId();
  const auto session =
    auth::ComputeRoleClosure(*auth::RolesOf(&ctx), session_role);
  if (role.oid != session_role && !session.is_superuser &&
      !session.CanSet(role.oid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied to set role \"", name, "\""));
  }
  conn.SetEffectiveRole(role.oid);
  RefreshSuperuser(conn);
}

void SetSessionAuthCallback(duckdb::ClientContext& ctx, duckdb::SetScope,
                            duckdb::Value& value) {
  const auto name = value.ToString();
  auto& conn = ConnectionContext::Get(ctx);
  const auto& role = RoleNamed(ctx, name);
  const auto login = conn.GetLoginRoleId();
  if (role.oid != login && !auth::ClosureFor(&ctx, login)->is_superuser) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied to set session authorization \"", name, "\""));
  }
  conn.SetSessionRole(role.oid);
  conn.SetSetting("role", "none", false);
  RefreshSuperuser(conn);
}

void ResetSessionAuthCallback(duckdb::ClientContext& ctx, duckdb::SetScope) {
  auto& conn = ConnectionContext::Get(ctx);
  conn.ResetIdentity();
  conn.SetSetting("role", "none", false);
  RefreshSuperuser(conn);
}

void NoOverwriteClientEncoding(duckdb::ClientContext& ctx, duckdb::SetScope,
                               duckdb::Value& value) {
  auto canonicalize = [](std::string_view name) {
    if (name.size() >= 2 && (name.front() == '\'' || name.front() == '"') &&
        name.front() == name.back()) {
      name.remove_prefix(1);
      name.remove_suffix(1);
    }
    auto cleaned_str =
      absl::StrReplaceAll(name, {{"-", ""}, {"_", ""}, {" ", ""}});
    absl::AsciiStrToUpper(&cleaned_str);
    return cleaned_str;
  };

  duckdb::Value current;
  bool got_current =
    ctx.TryGetCurrentSetting("client_encoding", current) && !current.IsNull();
  std::string new_str = value.IsNull() ? std::string{} : value.ToString();
  std::string new_canonical = canonicalize(new_str);
  if (got_current && canonicalize(current.ToString()) == new_canonical) {
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                  ERR_MSG("parameter \"client_encoding\" cannot be changed "
                          "from \"",
                          got_current ? current.ToString() : std::string{},
                          "\" to \"", new_str, "\""));
}

void CheckTimeZone(duckdb::ClientContext&, duckdb::SetScope,
                   duckdb::Value& value) {
  if (value.IsNull()) {
    return;
  }
  const auto& raw = duckdb::StringValue::Get(value);
  const auto text = absl::StripAsciiWhitespace(raw);
  double hours = 0;
  const auto parsed = fast_float::from_chars_advanced(
    text.data(), text.data() + text.size(), hours,
    fast_float::parse_options{fast_float::chars_format::general |
                              fast_float::chars_format::allow_leading_plus});
  std::string zone;
  if (!text.empty() && parsed.ec == std::errc{} &&
      parsed.ptr == text.data() + text.size()) {
    const auto minutes = std::lround(hours * duckdb::Interval::MINS_PER_HOUR);
    zone = absl::StrCat(
      "GMT", duckdb::Time::ToUTCOffset(
               static_cast<int>(minutes / duckdb::Interval::MINS_PER_HOUR),
               static_cast<int>(minutes % duckdb::Interval::MINS_PER_HOUR)));
  } else {
    zone = raw;
  }
  std::string error;
  if (!duckdb::ICUHelpers::GetTimeZone(zone, &error)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"TimeZone\": \"", raw, "\""));
  }
  value = duckdb::Value{std::move(zone)};
}

void CheckDateStyle(duckdb::ClientContext&, duckdb::SetScope,
                    duckdb::Value& value) {
  if (value.IsNull()) {
    return;
  }
  const std::string raw = value.ToString();
  for (std::string_view field : absl::StrSplit(raw, ',', absl::SkipEmpty())) {
    const auto token = absl::AsciiStrToUpper(absl::StripAsciiWhitespace(field));
    static constexpr std::string_view kKnown[] = {
      "ISO", "SQL", "POSTGRES", "GERMAN", "YMD", "DMY", "MDY", "US", "DEFAULT"};
    const bool ok =
      absl::StartsWith(token, "EURO") || absl::StartsWith(token, "NONEURO") ||
      absl::c_any_of(kKnown, [&](std::string_view k) { return k == token; });
    if (!ok) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"DateStyle\": \"", raw, "\""));
    }
  }
}

void CheckIntervalStyle(duckdb::ClientContext&, duckdb::SetScope,
                        duckdb::Value& value) {
  if (value.IsNull()) {
    return;
  }
  const auto token = absl::AsciiStrToUpper(value.ToString());
  if (token != "POSTGRES" && token != "POSTGRES_VERBOSE" &&
      token != "SQL_STANDARD" && token != "ISO_8601") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter \"IntervalStyle\": "
                            "\"",
                            value.ToString(), "\""));
  }
}

void CheckApplicationName(duckdb::ClientContext&, duckdb::SetScope,
                          duckdb::Value& value) {
  if (value.IsNull()) {
    return;
  }
  const std::string raw = value.ToString();
  std::string clean;
  clean.reserve(raw.size());
  bool dirty = false;
  for (const unsigned char c : raw) {
    if (c < 32 || c > 126) {
      absl::StrAppend(&clean, "\\x", absl::Hex(c, absl::kZeroPad2));
      dirty = true;
    } else {
      clean.push_back(static_cast<char>(c));
    }
  }
  if (dirty) {
    value = duckdb::Value{clean};
  }
}

constexpr std::pair<std::string_view, VariableDescription>
  kEngineVariableDescription[] = {
    {
      "sdb_ai_text_default_secret",
      {
        LogicalTypeId::VARCHAR,
        "Name of the openai secret used by ai_generate, ai_classify, "
        "ai_classify_labels, ai_extract, ai_filter, ai_translate, ai_redact, "
        "ai_score, ai_rerank, ai_agg and ai_summarize_agg when the call does "
        "not pass secret_name. Default: '' (no default).",
        [] { return duckdb::Value{""}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_embedding_default_secret",
      {
        LogicalTypeId::VARCHAR,
        "Name of the openai secret used by ai_embed and ai_similarity when "
        "the call does not pass secret_name. Default: '' (no default).",
        [] { return duckdb::Value{""}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_system_one_default_secret",
      {
        LogicalTypeId::VARCHAR,
        "Name of the typesafe secret used by ai_system_one when the call does "
        "not pass secret_name. Default: '' (no default).",
        [] { return duckdb::Value{""}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_throw_on_error",
      {
        LogicalTypeId::BOOLEAN,
        "When true, a row whose AI function request fails fails the query; "
        "when false, that row returns NULL. Authentication, not-found, "
        "validation (422) and exhausted-quota (429 insufficient_quota) errors "
        "always fail the query. Default: true.",
        [] { return duckdb::Value::BOOLEAN(true); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_throw_on_quota_exceeded",
      {
        LogicalTypeId::BOOLEAN,
        "When true, exceeding sdb_ai_max_api_calls_per_query or "
        "sdb_ai_max_output_tokens_per_query fails the query; when false, the "
        "remaining rows return NULL. Default: true.",
        [] { return duckdb::Value::BOOLEAN(true); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_max_api_calls_per_query",
      {
        LogicalTypeId::UINTEGER,
        "Maximum number of AI provider requests a single query may send. "
        "0 = unlimited. Default: 0.",
        [] { return duckdb::Value::UINTEGER(0); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_max_output_tokens_per_query",
      {
        LogicalTypeId::UINTEGER,
        "Maximum number of output tokens, as reported by the provider, a "
        "single query may consume; checked before each request, so requests "
        "already in flight may exceed it. 0 = unlimited. Default: 0.",
        [] { return duckdb::Value::UINTEGER(0); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_max_retries",
      {
        LogicalTypeId::UINTEGER,
        "How many times an AI provider request is retried after a connection "
        "error or HTTP 408, 429, 5xx or 529. Default: 3.",
        [] { return duckdb::Value::UINTEGER(3); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_retry_initial_delay_ms",
      {
        LogicalTypeId::UINTEGER,
        "Delay before the first AI provider retry, in milliseconds; each "
        "further retry doubles it, up to 60 seconds. A Retry-After response "
        "header overrides it, up to 60 "
        "seconds. Default: 500.",
        [] { return duckdb::Value::UINTEGER(500); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ai_request_timeout",
      {
        LogicalTypeId::UINTEGER,
        "Timeout of a single AI provider request, in seconds. Default: 120.",
        [] { return duckdb::Value::UINTEGER(120); },
        RejectZero<"sdb_ai_request_timeout">,
      },
    },
    {
      "sdb_ai_max_concurrent_requests",
      {
        LogicalTypeId::UINTEGER,
        "Maximum number of AI provider requests a query has in flight, across "
        "all of its AI calls and threads. Requests are sent by async tasks "
        "(async_threads) and by the threads that evaluate the calls. "
        "Default: 16.",
        [] { return duckdb::Value::UINTEGER(16); },
        RejectZero<"sdb_ai_max_concurrent_requests">,
      },
    },
    {
      "sdb_ai_embedding_max_batch_size",
      {
        LogicalTypeId::UINTEGER,
        "Maximum number of texts ai_embed and ai_similarity send in one "
        "embeddings request. Default: 100.",
        [] { return duckdb::Value::UINTEGER(100); },
        RejectZero<"sdb_ai_embedding_max_batch_size">,
      },
    },
    {
      "sdb_ai_allow_insecure_endpoint",
      {
        LogicalTypeId::BOOLEAN,
        "When false, AI functions refuse a secret whose base_url sends "
        "requests over plain http:// to a host other than localhost, "
        "127.0.0.0/8 or ::1, because the prompts and the API key would "
        "travel unencrypted. Default: false.",
        [] { return duckdb::Value::BOOLEAN(false); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "extra_float_digits",
      {
        LogicalTypeId::INTEGER,
        "Sets the number of digits displayed for floating-point values.",
        [] { return duckdb::Value{"1"}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto n = value.GetValue<int32_t>();
          if (!(-15 <= n && n <= 3)) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"extra_float_digits\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "bytea_output",
      {
        LogicalTypeId::VARCHAR,
        "Sets the output format for bytea.",
        [] { return duckdb::Value{"hex"}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          if (!magic_enum::enum_cast<ByteaOutput>(value.ToString(),
                                                  magic_enum::case_insensitive)
                 .has_value()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"bytea_output\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "xmloption",
      {
        LogicalTypeId::VARCHAR,
        "Sets whether XML data in implicit parsing and serialization "
        "operations is to be considered as documents or content fragments.",
        [] { return duckdb::Value{"content"}; },
        OneOfEnum<pg::XmlOption, "xmloption">,
      },
    },
};

constexpr std::pair<std::string_view, VariableDescription>
  kVariableDescription[] = {
    // serenedb specific variables
    {
      "hba",
      {
        LogicalTypeId::VARCHAR,
        "Host-based authentication ruleset (pg_hba.conf syntax) as a single "
        "string: one rule per line, first match wins, applied to connections "
        "opened after the SET. An un-removable local + loopback trust rule is "
        "force-prepended so a bad ruleset cannot lock you out; an empty value "
        "restores the default (SCRAM for every role). Server-global.",
        [] { return duckdb::Value{""}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          if (auto err =
                network::pg::hba::SetHbaFromTextString(value.ToString())) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid hba ruleset: ", *err));
          }
        },
        [](duckdb::ClientContext&, duckdb::SetScope) {
          // RESET => default
          if (auto err = network::pg::hba::SetHbaFromTextString("")) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG(*err));
          }
        },
        duckdb::SetScope::GLOBAL,
      },
    },
#ifdef SDB_FAULT_INJECTION
    {
      "sdb_faults",
      {
        LogicalTypeId::VARCHAR,
        "Fault injection control. SET sdb_faults = 'name' to add a failure "
        "point, SET sdb_faults = '-name' to remove one, RESET sdb_faults to "
        "clear all and release parked threads. Superuser only: the "
        "failure-point registry is "
        "process-global, so an armed point fires for every session.",
        [] { return duckdb::Value{""}; },
        [](duckdb::ClientContext& ctx, duckdb::SetScope, duckdb::Value& value) {
          RequireFaultSuperuser(ctx);
          auto s = value.ToString();
          if (s.starts_with('-')) {
            if (!duckdb::FaultPoints::Disarm(std::string_view{s}.substr(1))) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                              ERR_MSG("failure point '", s, "' not set"));
            }
          } else {
            if (!duckdb::FaultPoints::Arm(s)) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                              ERR_MSG("failure point '", s, "' already set"));
            }
            SDB_WARN(GENERAL, "activating intentional failure point '", s,
                     "'. the server will misbehave!");
          }
          auto points = duckdb::FaultPoints::List();
          value = duckdb::Value(absl::StrJoin(points, ","));
        },
        [](duckdb::ClientContext& ctx, duckdb::SetScope) {
          RequireFaultSuperuser(ctx);
          duckdb::FaultPoints::Clear();
        },
        // SESSION scope, though the registry behind it is process-global: it
        // is the only scope that works. GLOBAL is refused inside a
        // transaction, and every crash-recovery test arms its fault inside an
        // uncommitted txn; LOCAL would promise a rollback the registry cannot
        // give. PG's PGC_SUSET developer knobs are declared the same way --
        // session-scoped and superuser-gated -- and the gate is what makes the
        // mismatch safe: only a superuser can reach the global registry.
        duckdb::SetScope::SESSION,
      },
    },
#endif
#ifdef D_ASSERT_IS_ENABLED
    {
      "debug_verification",
      {
        LogicalTypeId::BOOLEAN,
        "Toggle the engine's debug Verify() calls. SET debug_verification = "
        "false to disable verification projections in EXPLAIN and speed "
        "up tests in debug builds. Default: false.",
        [] { return duckdb::Value::BOOLEAN(false); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          duckdb::g_debug_verify_enabled.store(value.GetValue<bool>(),
                                               std::memory_order_relaxed);
        },
        [](duckdb::ClientContext&, duckdb::SetScope) {
          duckdb::g_debug_verify_enabled.store(false,
                                               std::memory_order_relaxed);
        },
        duckdb::SetScope::GLOBAL,
      },
    },
#endif
    // Logging knobs (level, type filters, storage, on/off) live in duckdb's
    // built-in settings: logging_level / enable_logging / enabled_log_types
    // / disabled_log_types / logging_storage / logging_mode. The previous
    // sdb_log_level extension option was dropped in favour of those.
    {
      "sdb_ivf_search_nprobe",
      {
        LogicalTypeId::INTEGER,
        "Number of IVF cluster lists each segment scans per vector-similarity "
        "query. Higher values improve recall at the cost of latency. A value "
        "is used as written. -1 (the default) lets the engine choose per "
        "segment: 1.3 * log10(max(LIMIT, 10)) * sqrt(lists), where lists is "
        "the segment's rows over the index's posting size, which keeps recall "
        "near 0.95 at any LIMIT and segment size.",
        [] { return duckdb::Value::INTEGER(-1); },
        PositiveOrMinusOne<"sdb_ivf_search_nprobe">,
      },
    },
    {
      "sdb_ivf_max_search_fanout",
      {
        LogicalTypeId::INTEGER,
        "Upper bound on the beam of the descent through a multi-level IVF "
        "centroid tree, where each level keeps the beam\'s worth of its "
        "nearest centroids and scores only their children. The beam follows "
        "sdb_ivf_search_nprobe as the query resolves it; a narrower one "
        "scores fewer centroids at some recall cost. Applied after "
        "sdb_ivf_min_search_fanout. -1 (the default) leaves the beam "
        "unbounded.",
        [] { return duckdb::Value::INTEGER(-1); },
        PositiveOrMinusOne<"sdb_ivf_max_search_fanout">,
      },
    },
    {
      "sdb_ivf_min_search_fanout",
      {
        LogicalTypeId::INTEGER,
        "Lower bound on the beam of the descent through a multi-level IVF "
        "centroid tree, where each level keeps the beam\'s worth of its "
        "nearest centroids and scores only their children. The beam follows "
        "sdb_ivf_search_nprobe as the query resolves it; a wider one reaches "
        "clusters a narrow descent misses, and one as wide as the segment\'s "
        "list count makes the descent exact. -1 (the default) leaves the "
        "beam unbounded.",
        [] { return duckdb::Value::INTEGER(-1); },
        PositiveOrMinusOne<"sdb_ivf_min_search_fanout">,
      },
    },
    {
      "sdb_hnsw_ef_search",
      {
        LogicalTypeId::INTEGER,
        "Search-time beam width (ef) of each segment's HNSW search. Higher "
        "values improve recall at the cost of latency. A value is used as "
        "written, floored only at what a segment must return for the query's "
        "LIMIT. -1 (the default) lets the engine choose: the index's "
        "ef_construction or the LIMIT, whichever is larger, so an untuned "
        "query keeps its recall at any LIMIT. With a quantized index every "
        "hit of the beam is rescored exactly.",
        [] { return duckdb::Value::INTEGER(-1); },
        PositiveOrMinusOne<"sdb_hnsw_ef_search">,
      },
    },
    {
      "sdb_hnsw_filter_mode",
      {
        LogicalTypeId::VARCHAR,
        "How an HNSW vector index answers a query with a WHERE: 'auto' picks "
        "by the predicate's estimated selectivity, and walks as 'twohop' "
        "where a vector's code is long enough that crossing a rejected row "
        "costs less than scoring it; 'scan' scores every row "
        "the predicate admits; 'walk' walks the graph scoring every "
        "neighbour and passing through rejected rows; 'prune' walks scoring "
        "and expanding admitted rows only; 'twohop' walks expanding a "
        "rejected row's neighbours in its place; 'bridge' walks scoring every "
        "neighbour but expanding a rejected row into admitted ones only. "
        "Default 'auto'.",
        [] { return duckdb::Value{"auto"}; },
        OneOfEnum<irs::HnswFilterMode, "sdb_hnsw_filter_mode">,
      },
    },
    {
      "sdb_hnsw_column_filter",
      {
        LogicalTypeId::VARCHAR,
        "How an HNSW graph walk answers a predicate the columnstore can "
        "evaluate: 'fold' evaluates one only the columnstore answers over the "
        "whole segment before the walk, and takes one the index answers from "
        "the index; 'read' reads the columns of each row the walk reaches, "
        "including for predicates the index answers; 'auto' reads while the "
        "walk is expected to reach few enough rows for that to cost less than "
        "the fold, or than the index where the index answers the predicate, "
        "weighing what one read costs in the columns' encodings. Default "
        "'auto'.",
        [] { return duckdb::Value{"auto"}; },
        OneOfEnum<irs::HnswColumnFilter, "sdb_hnsw_column_filter">,
      },
    },
    {
      "sdb_ann_force_exact",
      {
        LogicalTypeId::BOOLEAN,
        "When true, a vector search (ORDER BY <distance> LIMIT k, or a "
        "distance "
        "range) returns the exact answer instead of walking the ANN index, "
        "split across the "
        "scan's workers. Every row with a vector is considered; where an hnsw "
        "index stores 8-bit codes, a row's stored vector is read only if its "
        "code leaves it a chance at the top k. Default false, which leaves the "
        "choice to the engine.",
        [] { return duckdb::Value::BOOLEAN(false); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_ivf_sample_factor",
      {
        LogicalTypeId::DOUBLE,
        "Fraction of rows used to train the IVF centroid tree "
        "(sample_size = sample_factor * N), captured into the index config at "
        "CREATE INDEX. Any value in (0, 1]. Default 0.2.",
        [] { return duckdb::Value::DOUBLE(0.2); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto f = value.GetValue<double>();
          if (f <= 0.0 || f > 1.0) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"sdb_ivf_sample_factor\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "sdb_ivf_posting_size",
      {
        LogicalTypeId::INTEGER,
        "Target IVF posting-list size (leaf cap t), captured into the index "
        "config at CREATE INDEX. Smaller values force deeper multi-level "
        "centroid trees (useful for testing). Default 1024.",
        [] { return duckdb::Value::INTEGER(1024); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto n = value.GetValue<int32_t>();
          if (n < 1) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"sdb_ivf_posting_size\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "sdb_ann_rescore_width",
      {
        LogicalTypeId::DOUBLE,
        "Rescore width z for a quantized vector-similarity query, HNSW and "
        "IVF alike: the search runs on quantized codes, and a candidate from "
        "any segment is read back at full precision while its code score plus "
        "z times the code's estimated error could still beat the k-th best "
        "full-precision score found so far, so a segment holding many of the "
        "nearest neighbours gets more of them rescored and a segment holding "
        "none gets none. A larger z rescores more and misses fewer: a "
        "neighbour sitting exactly at the k-th score is missed with the "
        "probability that a normal error exceeds z standard deviations. 0 "
        "disables the rescore: the query answers from the codes, which is "
        "faster and caps recall at whatever the codes can tell apart. -1 (the "
        "default) uses 2 for sq8 and 1-bit rabitq, 3 for tq and multi-bit "
        "rabitq, 4 for usq8, 5 for sq4, 6 for usq4, 7 for osq at 4 or more "
        "bits, and 0 for fp16 and bf16, which answer from their codes; pq uses "
        "2 on an ivf index and 3 on an hnsw index, bq 1 and 3, and osq at 1 or "
        "2 bits 3 and 2. "
        "Unquantized (quant = \'none\') indexes are never rescored.",
        [] { return duckdb::Value::DOUBLE(-1); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto n = value.GetValue<double>();
          if (!std::isfinite(n) || (n < 0.0 && n != -1.0)) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"sdb_ann_rescore_width\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "sdb_levenshtein_max_terms",
      {
        LogicalTypeId::INTEGER,
        "The maximum number of dictionary terms a fuzzy predicate "
        "(`ts_levenshtein`) expands to per index segment. Terms closest to the "
        "query survive; the rest neither match nor contribute to scoring. "
        "Higher values improve recall on wide expansions at the cost of "
        "per-query work. 0 removes the cap, so every term within the edit "
        "distance matches. Default 50.",
        [] { return duckdb::Value::INTEGER(50); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto n = value.GetValue<int32_t>();
          if (n < 0) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"sdb_levenshtein_max_terms\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "sdb_pattern_cache_size",
      {
        LogicalTypeId::UBIGINT,
        "Bytes of compiled search patterns (`ts_regexp`, `ts_like`, LIKE and "
        "fused alternations over an inverted index) kept across queries, so "
        "a pattern is compiled once per server rather than once per query. "
        "The least recently used patterns are dropped first; a pattern in use "
        "by a running query stays alive until it finishes. 0, the default, "
        "keeps nothing: each query compiles its own patterns. Server-global.",
        [] {
          return duckdb::Value::UBIGINT(irs::PatternCache::kDefaultCapacity);
        },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          irs::PatternCache::Instance().SetCapacity(value.GetValue<uint64_t>());
        },
        [](duckdb::ClientContext&, duckdb::SetScope) {
          irs::PatternCache::Instance().SetCapacity(
            irs::PatternCache::kDefaultCapacity);
        },
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      kMaxWalSizeSetting,
      {
        LogicalTypeId::VARCHAR,
        "Size of the write-ahead log (WAL) written since the last snapshot at "
        "which the server writes a new snapshot and removes the WAL files it "
        "covers, such as '1GB' or '64MB'. Bounds the WAL on disk and the part "
        "of it a restart replays. Default '1GB'. Server-global.",
        [] { return duckdb::Value{"1GB"}; },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          catalog::Transactions::Get().SetMaxLogBytes(
            ParseMaxWalSize(value.ToString()));
        },
        [](duckdb::ClientContext&, duckdb::SetScope) {
          catalog::Transactions::Get().SetMaxLogBytes(
            catalog::Transactions::kDefaultMaxLogBytes);
        },
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      "sdb_job_history_size",
      {
        LogicalTypeId::UBIGINT,
        "Number of recent job runs, across all jobs, that sdb_job_runs() "
        "returns; the oldest run is dropped first. 0 keeps none. Default "
        "1024. Server-global.",
        [] {
          return duckdb::Value::UBIGINT(JobScheduler::kDefaultHistorySize);
        },
        nullptr,
        nullptr,
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      "sdb_job_max_depth",
      {
        LogicalTypeId::UINTEGER,
        "Maximum number of job runs in one chain of EXECUTE JOB calls, where "
        "a job's body executes another job; a run that would go deeper fails. "
        "Default 16. Server-global.",
        [] { return duckdb::Value::UINTEGER(16); },
        nullptr,
        nullptr,
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      "sdb_stack_trace_timeout",
      {
        LogicalTypeId::UINTEGER,
        "How long sdb_stack_trace() waits for each thread to report its "
        "stack, in milliseconds, from 1 to 10000; a thread that does not "
        "report in time is returned with no frames. Default: 100.",
        [] { return duckdb::Value::UINTEGER(100); },
        StackTraceTimeout,
      },
    },
    {
      "sdb_disable_top_k_optimization",
      {
        LogicalTypeId::BOOLEAN,
        "When true, the optimizer skips pulling `ORDER BY <scorer>(...) DESC "
        "LIMIT k` into the inverted-index scan, so block-max score pruning "
        "never engages. Default: false (optimization on).",
        [] { return duckdb::Value::BOOLEAN(false); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_index_profile_nodes",
      {
        LogicalTypeId::BOOLEAN,
        "When true, a profiled inverted-index scan also times the nested "
        "parts of its execution plans, at a cost per document. Default: "
        "false.",
        [] { return duckdb::Value::BOOLEAN(false); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_lookup_join_source_hop",
      {
        LogicalTypeId::BOOLEAN,
        "When true, a LOOKUP_JOIN over an inverted index that returns only "
        "source columns reads the row keys from the index in one LOOKUP_JOIN "
        "and the source columns in a second one. Default: false.",
        [] { return duckdb::Value::BOOLEAN(false); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      "sdb_compact_target_segments",
      {
        LogicalTypeId::UINTEGER,
        "How many segments VACUUM (COMPACT_*) leaves in a table. 0 or "
        "1 (default) merges every segment into one; a larger N splits the "
        "segments into N disjoint groups, merges each group into one segment "
        "and stops there, so no single merge holds the whole table. A table "
        "with N segments or fewer keeps them, each rewritten into one file if "
        "CREATE INDEX added files to it. Default 1.",
        [] { return duckdb::Value::UINTEGER(1); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      kRowGroupSizeSetting,
      {
        LogicalTypeId::UINTEGER,
        "Default columnstore row-group size for newly created tables and "
        "inverted indexes over views. Their WITH (row_group_size = ...) "
        "overrides it. Reads from existing ones are unaffected. Default: "
        "122'880.",
        [] { return duckdb::Value::UINTEGER(DEFAULT_ROW_GROUP_SIZE); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          const auto n = value.GetValue<uint32_t>();
          if (n == 0 || n % STANDARD_VECTOR_SIZE != 0) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"row_group_size\": \"",
                                    value.ToString(),
                                    "\" (must be a positive multiple of the "
                                    "vector size ",
                                    STANDARD_VECTOR_SIZE, ")"));
          }
        },
      },
    },
    {
      kReindexIntervalSetting,
      {
        LogicalTypeId::UINTEGER,
        "Periodic reindex interval (ms) for newly created VIEW-backed "
        "inverted indexes: a non-zero value creates a job named after the "
        "index that runs the ordinary REINDEX road (up_to_date / delta / "
        "rebuild) as the index owner, AFTER the interval. Per-index "
        "WITH (reindex_interval = ...) overrides; ALTER INDEX SET "
        "retunes, creates or drops the job. 0 disables it. Hint-less iceberg "
        "sources refresh from the background only when the GLOBAL "
        "unsafe_enable_version_guessing is set. Default: 0.",
        [] { return duckdb::Value::UINTEGER(0); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      kCompactionIntervalSetting,
      {
        LogicalTypeId::UINTEGER,
        "Background compaction interval (ms) for newly created tables and "
        "inverted indexes over views. Their WITH (compaction_interval = ...) "
        "overrides it, ALTER TABLE / ALTER INDEX ... SET changes it later. 0 "
        "disables background compaction; VACUUM (COMPACT_*) still merges on "
        "demand. Default: 1000.",
        [] { return duckdb::Value::UINTEGER(1000); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      kSearchBackfillGroupBytesSetting,
      {
        LogicalTypeId::UBIGINT,
        "Bytes of existing segments a CREATE INDEX on a table rewrites "
        "before swapping them in and moving on. Bounds the build's peak disk "
        "(~2x one group) and the length of each publish; a value above the "
        "table's size means a single swap. 0 = no limit (one swap for the "
        "whole table). Default 1073741824 (1GB).",
        [] { return duckdb::Value::UBIGINT(uint64_t{1} << 30); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      kObjectCacheSizeSetting,
      {
        LogicalTypeId::UBIGINT,
        "Bytes the database's object cache may hold: decoded columnstore "
        "dictionaries, idle tokenizers and other reusable objects, evicted "
        "least recently used. 0 = an eighth of memory_limit, at least 256MB. "
        "Default 0. Server-global; only a superuser may change it.",
        [] { return duckdb::Value::UBIGINT(0); },
        [](duckdb::ClientContext& context, duckdb::SetScope,
           duckdb::Value& value) { SetObjectCacheSize(context, value); },
        [](duckdb::ClientContext& context, duckdb::SetScope) {
          SetObjectCacheSize(context, duckdb::Value::UBIGINT(0));
        },
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      kSegmentMemoryMaxSetting,
      {
        LogicalTypeId::UBIGINT,
        "In-memory bytes of committed rows, deletes and in-place updates a "
        "table holds before writing them to disk, and the bytes a parallel "
        "write to a table or "
        "the segment writer of an inverted index over a view fills before "
        "rolling over to a new on-disk segment (also the CREATE INDEX "
        "backfill commit cadence). Their WITH "
        "(segment_memory_max = ...) overrides it. A write to a table holds "
        "up to compaction_floor_segment_bytes of its own rows in memory; more "
        "go to disk as segments of their own, and to a segment of its own "
        "when the table already holds this much. Below 4294967296. Default "
        "268435456 (256MB).",
        [] {
          return duckdb::Value::UBIGINT(
            catalog::InvertedIndexSettings{}.segment_memory_max);
        },
        SegmentMemoryMax,
      },
    },
    {
      kSegmentDocsMaxSetting,
      {
        LogicalTypeId::UINTEGER,
        "Document count at which the segment writer of an inverted index over "
        "a view rolls over to a new on-disk segment. The index's WITH "
        "(segment_docs_max = ...) overrides it. 0 = unlimited (memory limit "
        "governs).",
        [] { return duckdb::Value::UINTEGER(0); },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value&) {},
      },
    },
    {
      kCompactionMaxSegmentsSetting,
      {
        LogicalTypeId::UINTEGER,
        "Maximum segments of a table or of an inverted index over a view "
        "merged by one background compaction. Their WITH "
        "(compaction_max_segments = ...) overrides it. Default 10.",
        [] {
          return duckdb::Value::UINTEGER(
            catalog::InvertedIndexSettings{}.compaction_max_segments);
        },
        RejectZero<"compaction_max_segments">,
      },
    },
    {
      kCompactionMaxSegmentsBytesSetting,
      {
        LogicalTypeId::UBIGINT,
        "Byte budget of one background compaction of a table or of an "
        "inverted index over a view (the tier target size). Their WITH "
        "(compaction_max_segments_bytes = ...) overrides it. Default "
        "5368709120 (5GB).",
        [] {
          return duckdb::Value::UBIGINT(
            catalog::InvertedIndexSettings{}.compaction_max_segments_bytes);
        },
        RejectZero<"compaction_max_segments_bytes">,
      },
    },
    {
      kCompactionFloorSegmentBytesSetting,
      {
        LogicalTypeId::UBIGINT,
        "Segments of a table or of an inverted index over a view below this "
        "size count as equal-sized for compaction candidate selection. Their "
        "WITH (compaction_floor_segment_bytes = ...) overrides it. Default "
        "2097152 (2MB).",
        [] {
          return duckdb::Value::UBIGINT(
            catalog::InvertedIndexSettings{}.compaction_floor_segment_bytes);
        },
        RejectZero<"compaction_floor_segment_bytes">,
      },
    },
    {
      kCompactionMaxAttachmentsSetting,
      {
        LogicalTypeId::UINTEGER,
        "Files a segment of a table holds besides its first, from CREATE "
        "INDEX and ALTER TABLE on existing rows, before background compaction "
        "rewrites it into one file. The table's WITH "
        "(compaction_max_attachments = ...) overrides it. Default 8.",
        [] {
          return duckdb::Value::UINTEGER(
            catalog::InvertedIndexSettings{}.compaction_max_attachments);
        },
        RejectZero<"compaction_max_attachments">,
      },
    },
    {
      kCompactionDeadRatioSetting,
      {
        LogicalTypeId::DOUBLE,
        "Share of the bytes of a segment of a table that later files of the "
        "segment replaced, at which background compaction rewrites it. The "
        "table's WITH (compaction_dead_ratio = ...) overrides it. Any value "
        "in (0, 1]. Default 0.5.",
        [] {
          return duckdb::Value::DOUBLE(
            catalog::InvertedIndexSettings{}.compaction_dead_ratio);
        },
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          const auto ratio = value.GetValue<double>();
          if (!(ratio > 0.0 && ratio <= 1.0)) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value for parameter "
                                    "\"compaction_dead_ratio\": \"",
                                    value.ToString(), "\""));
          }
        },
      },
    },
    {
      "client_encoding",
      {
        LogicalTypeId::VARCHAR,
        "Sets the client's character set encoding.",
        [] { return duckdb::Value{"UTF8"}; },
        NoOverwriteClientEncoding,
      },
    },
    {
      "application_name",
      {
        LogicalTypeId::VARCHAR,
        "Sets the application name to be reported in statistics and logs.",
        [] { return duckdb::Value{""}; },
        CheckApplicationName,
      },
    },
    {
      "in_hot_standby",
      {
        LogicalTypeId::BOOLEAN,
        "Shows whether hot standby is currently active.",
        [] { return duckdb::Value{false}; },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "integer_datetimes",
      {
        LogicalTypeId::BOOLEAN,
        "Shows whether datetimes are integer based.",
        [] { return duckdb::Value{true}; },
        NoOverwrite<"integer_datetimes">,
      },
    },
    {
      "scram_iterations",
      {
        LogicalTypeId::INTEGER,
        "Sets the iteration count for SCRAM secret generation.",
        [] { return duckdb::Value{"4096"}; },
        NoOverwrite<"scram_iterations">,
      },
    },
    {
      "server_encoding",
      {
        LogicalTypeId::VARCHAR,
        "Shows the server (database) character set encoding.",
        [] { return duckdb::Value{"UTF8"}; },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "server_version",
      {
        LogicalTypeId::VARCHAR,
        "Shows the server version.",
        [] { return duckdb::Value{pg::kPgServerVersion}; },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "server_version_num",
      {
        LogicalTypeId::INTEGER,
        "Shows the server version as an integer.",
        [] { return duckdb::Value::INTEGER(pg::kPgServerVersionNum); },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "archive_mode",
      {
        LogicalTypeId::VARCHAR,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{"off"}; },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "archive_command",
      {
        LogicalTypeId::VARCHAR,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{""}; },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "checkpoint_timeout",
      {
        LogicalTypeId::INTEGER,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value::INTEGER(300); },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "max_parallel_workers_per_gather",
      {
        LogicalTypeId::INTEGER,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value::INTEGER(2); },
      },
    },
    {
      "standard_conforming_strings",
      {
        LogicalTypeId::BOOLEAN,
        "Causes '...' strings to treat backslashes literally.",
        [] { return duckdb::Value{true}; },
        NoOverwrite<"standard_conforming_strings">,
      },
    },
    {
      "client_min_messages",
      {
        LogicalTypeId::VARCHAR,
        "Sets the message levels that are sent to the client.",
        [] { return duckdb::Value{"notice"}; },
        NoOverwrite<"client_min_messages">,
      },
    },
    {
      "lock_timeout",
      {
        LogicalTypeId::VARCHAR,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{"0"}; },
        NoOverwrite<"lock_timeout">,
      },
    },
    {
      "idle_in_transaction_session_timeout",
      {
        LogicalTypeId::VARCHAR,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{"0"}; },
        NoOverwrite<"idle_in_transaction_session_timeout">,
      },
    },
    {
      "transaction_timeout",
      {
        LogicalTypeId::VARCHAR,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{"0"}; },
        NoOverwrite<"transaction_timeout">,
      },
    },
    {
      "check_function_bodies",
      {
        LogicalTypeId::BOOLEAN,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{true}; },
        NoOverwrite<"check_function_bodies">,
      },
    },
    {
      "row_security",
      {
        LogicalTypeId::BOOLEAN,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{true}; },
      },
    },
    {
      "default_table_access_method",
      {
        LogicalTypeId::VARCHAR,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{"heap"}; },
        NoOverwrite<"default_table_access_method">,
      },
    },
    {
      "synchronize_seqscans",
      {
        LogicalTypeId::BOOLEAN,
        "Not used. Added for PostgreSQL compatibility only.",
        [] { return duckdb::Value{true}; },
      },
    },
    {
      "statement_timeout",
      {
        LogicalTypeId::VARCHAR,
        "Aborts any statement that takes more than the specified amount of "
        "time (milliseconds without a unit). 0 disables the timeout.",
        [] { return duckdb::Value{"0"}; },
        SetStatementTimeout,
        ResetStatementTimeout,
      },
    },
    {
      kWalReceiverTimeoutSetting,
      {
        LogicalTypeId::VARCHAR,
        "Terminates a logical replication worker whose publisher sent "
        "nothing for this long (milliseconds without a unit); 0 disables the "
        "timeout. Server-wide, superuser only.",
        [] { return duckdb::Value{"1min"}; },
        SetServerDuration<"wal_receiver_timeout", 1>,
        nullptr,
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      kWalReceiverStatusIntervalSetting,
      {
        LogicalTypeId::VARCHAR,
        "How often a logical replication worker reports its position to the "
        "publisher (seconds without a unit); 0 disables the periodic "
        "reports. Server-wide, superuser only.",
        [] { return duckdb::Value{"10s"}; },
        SetServerDuration<"wal_receiver_status_interval", 1000>,
        nullptr,
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      kWalRetrieveRetryIntervalSetting,
      {
        LogicalTypeId::VARCHAR,
        "How long a failed logical replication worker waits before it "
        "reconnects (milliseconds without a unit). Server-wide, superuser "
        "only.",
        [] { return duckdb::Value{"5s"}; },
        SetServerDuration<"wal_retrieve_retry_interval", 1>,
        nullptr,
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      kMaxSyncWorkersPerSubscriptionSetting,
      {
        LogicalTypeId::UINTEGER,
        "How many tables one subscription copies at the same time during "
        "its initial synchronization. Server-wide, superuser only.",
        [] { return duckdb::Value::UINTEGER(2); },
        nullptr,
        nullptr,
        duckdb::SetScope::GLOBAL,
      },
    },
    {
      "session_replication_role",
      {
        .type = LogicalTypeId::VARCHAR,
        .description =
          "Sets the session's behavior for triggers and rewrite rules.",
        .default_value = [] { return duckdb::Value{"origin"}; },
        .set_callback = SetReplicationRole,
        .rebind = true,
      },
    },
    {
      "session_authorization",
      {
        .type = LogicalTypeId::VARCHAR,
        .description = "Sets the current session's user name.",
        .default_value =
          [] { return duckdb::Value{irs::StaticStrings::kDefaultUser}; },
        .set_callback = SetSessionAuthCallback,
        .reset_callback = ResetSessionAuthCallback,
        .no_reset_all = true,
      },
    },
    {
      "role",
      {
        .type = LogicalTypeId::VARCHAR,
        .description = "Sets the current role.",
        .default_value = [] { return duckdb::Value{"none"}; },
        .set_callback = SetRoleCallback,
        .reset_callback = ResetRoleCallback,
        .no_reset_all = true,
      },
    },
    {
      kDefaultTablespaceSetting,
      {
        LogicalTypeId::VARCHAR,
        "The tablespace tables and inverted indexes on views are created in "
        "when CREATE names none. Default: '' (the database's own tablespace).",
        [] { return duckdb::Value{""}; },
        SetDefaultTablespace,
      },
    },
    {
      "is_superuser",
      {
        LogicalTypeId::BOOLEAN,
        "Shows whether the current session's user is a superuser.",
        [] { return duckdb::Value{true}; },
        nullptr,  // refused via kUnchangeableSettings
      },
    },
    {
      "DateStyle",
      {
        LogicalTypeId::VARCHAR,
        "Sets the display format for date and time values.",
        [] { return duckdb::Value{"ISO, MDY"}; },
        CheckDateStyle,
      },
    },
    {
      "IntervalStyle",
      {
        LogicalTypeId::VARCHAR,
        "Sets the display format for interval values.",
        [] { return duckdb::Value{"postgres"}; },
        CheckIntervalStyle,
      },
    },
    {
      "TimeZone",
      {
        .type = LogicalTypeId::VARCHAR,
        .description =
          "Sets the time zone for displaying and interpreting time stamps.",
        .default_value = [] { return duckdb::Value{"Etc/UTC"}; },
        .set_callback = CheckTimeZone,
        .rebind = true,
      },
    },
    {
      "max_identifier_length",
      {
        LogicalTypeId::INTEGER,
        "Shows the maximum identifier length. SereneDB keeps longer "
        "identifiers in full.",
        [] { return duckdb::Value::INTEGER(63); },
      },
    },
    {
      "max_index_keys",
      {
        LogicalTypeId::INTEGER,
        "Shows the maximum number of index keys. Clients read it as the bound "
        "of index and constraint key arrays, such as pg_index.indkey and "
        "pg_constraint.conkey.",
        [] { return duckdb::Value::INTEGER(32); },
      },
    },
};

const duckdb::case_insensitive_set_view_t kVariableIndex = [] {
  duckdb::case_insensitive_set_view_t m;
  m.reserve(std::size(kEngineVariableDescription) +
            std::size(kVariableDescription));
  for (const auto& entry : kEngineVariableDescription) {
    m.emplace(entry.first);
  }
  for (const auto& entry : kVariableDescription) {
    m.emplace(entry.first);
  }
  return m;
}();

}  // namespace

std::string_view GetOriginalName(std::string_view name) {
  auto it = kVariableIndex.find(name);
  if (it == kVariableIndex.end()) {
    return {};
  }
  return *it;
}

// Settings a client may never change, refused for the lifetime of the process
// by OnSettingChange.
const duckdb::case_insensitive_set_view_t kUnchangeableSettings = {
  // Describes how this process is wired rather than a preference, and is pinned
  // at startup in
  // ConfigureServerDBConfig.
  "external_threads",
  // Read-only in PostgreSQL, where reporting the value is the whole point of
  // the GUC.
  "archive_command",
  "archive_mode",
  "checkpoint_timeout",
  "data_directory",
  "in_hot_standby",
  "is_superuser",
  "max_identifier_length",
  "max_index_keys",
  "server_encoding",
  "server_version",
  "server_version_num",
};

bool IsUnchangeableSetting(std::string_view name) {
  return kUnchangeableSettings.contains(name);
}

const duckdb::case_insensitive_set_view_t kNonTransactionalSettings = {
  "sdb_faults",
};

bool IsNonTransactionalSetting(std::string_view name) {
  return kNonTransactionalSettings.contains(name);
}

void RequireSuperuserToSetGlobal(duckdb::ClientContext& ctx,
                                 std::string_view name) {
  RequireSuperuser(ctx, name,
                   "Only roles with the SUPERUSER attribute may change the "
                   "server-wide value of a parameter.");
}

namespace {

void TryRegister(duckdb::DBConfig& config, std::string_view name,
                 const VariableDescription& desc) {
  duckdb::optional_ptr<const duckdb::ConfigurationOption> option;
  const duckdb::Identifier setting{name};
  if (config.TryGetSettingIndex(setting, option).IsValid()) {
    return;  // already registered or built-in
  }
  config.AddExtensionOption(
    setting, std::string{desc.description}, duckdb::LogicalType{desc.type},
    desc.default_value ? desc.default_value() : duckdb::Value{},
    desc.set_callback, desc.reset_callback, desc.scope,
    desc.no_reset_all || IsUnchangeableSetting(name), desc.rebind);
}

}  // namespace
namespace connector {

void RegisterConfigVariables(duckdb::DBConfig& config) {
  for (const auto& [name, desc] : kEngineVariableDescription) {
    TryRegister(config, name, desc);
  }
  for (const auto& [name, desc] : kVariableDescription) {
    TryRegister(config, name, desc);
  }
}

duckdb::Value ValidateSetting(duckdb::ClientContext& context,
                              std::string_view name,
                              const duckdb::Value& value) {
  if (name == kBlockSizeSetting) {
    auto result = value.CastAs(context, duckdb::LogicalType::UINTEGER);
    const auto n = result.GetValue<uint32_t>();
    if (!duckdb::IsPowerOfTwo(n) || n < duckdb::Storage::MIN_BLOCK_ALLOC_SIZE ||
        n > duckdb::Storage::MAX_BLOCK_ALLOC_SIZE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"block_size\": \"",
                result.ToString(), "\" (must be a power of two from ",
                duckdb::Storage::MIN_BLOCK_ALLOC_SIZE, " to ",
                duckdb::Storage::MAX_BLOCK_ALLOC_SIZE, ")"));
    }
    return result;
  }
  duckdb::ExtensionOption option;
  duckdb::DBConfig::GetConfig(context).TryGetExtensionOption(
    duckdb::Identifier{name}, option);
  auto result = value.CastAs(context, option.type);
  option.set_function(context, duckdb::SetScope::AUTOMATIC, result);
  return result;
}

}  // namespace connector
}  // namespace sdb
