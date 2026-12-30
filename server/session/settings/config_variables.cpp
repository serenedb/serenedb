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
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <bit>
#include <cmath>
#include <iterator>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <string>
#include <string_view>

#include "iresearch/index/column_info.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/terms/pattern_cache.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/string/fixed_string.hpp"
#include "server/app/run_history.hpp"
#include "server/app/version.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/types/bytea.hpp"
#include "server/function/types/xml.hpp"
#include "server/network/auth/hba.hpp"
#include "server/network/auth/ident_map.hpp"
#include "server/network/http/client.hpp"
#include "server/replication/settings.hpp"
#include "server/replication/worker_slots.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/config.hpp"
#include "server/session/settings/config_variable_names.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/store_options.hpp"

namespace sdb {
namespace {

constexpr std::pair<std::string_view, double> kTimeUnits[] = {
  {"us", 0.001},  {"ms", 1},      {"s", 1000},
  {"min", 60000}, {"h", 3600000}, {"d", 86400000},
};

}  // namespace

int64_t ParseDurationMillis(std::string_view name, std::string_view text,
                            double unitless_ms) {
  auto trimmed = absl::StripAsciiWhitespace(text);
  const bool negative = trimmed.starts_with('-');
  if (negative || trimmed.starts_with('+')) {
    trimmed.remove_prefix(1);
  }
  const char* const begin = trimmed.data();
  const char* const end = begin + trimmed.size();
  const bool hex = trimmed.size() > 2 &&
                   absl::StartsWithIgnoreCase(trimmed, "0x") &&
                   absl::IsHexDigit(trimmed[2]);
  const auto octal_digits =
    std::min(trimmed.find_first_not_of("01234567"), trimmed.size());
  const bool octal =
    octal_digits > 1 && trimmed[0] == '0' &&
    trimmed.find_first_of("89.eE", octal_digits) != octal_digits;
  double number = 0;
  const auto [ptr, ec] = [&] -> fast_float::from_chars_result {
    if (!hex && !octal) {
      return fast_float::from_chars(begin, end, number);
    }
    uint64_t integer = 0;
    const auto result =
      fast_float::from_chars(begin + (hex ? 2 : 1), end, integer, hex ? 16 : 8);
    number = static_cast<double>(integer);
    return result;
  }();
  if (ec != std::errc{} || !std::isfinite(number) || trimmed.starts_with('-')) {
    duckdb::Settings::ThrowInvalidValue(name, text);
  }
  const auto unit = absl::StripLeadingAsciiWhitespace(
    trimmed.substr(static_cast<size_t>(ptr - trimmed.data())));
  double ms = negative ? -number : number;
  if (unit.empty()) {
    ms *= unitless_ms;
  } else {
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
    ms *= it->second;
    if (it != std::begin(kTimeUnits)) {
      const auto smaller = std::prev(it)->second;
      ms = std::rint(ms / smaller) * smaller;
    }
  }
  ms = std::rint(ms);
  if (ms < 0 || ms > std::numeric_limits<int32_t>::max()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(absl::StrFormat("%g", ms),
                            " ms is outside the valid range for parameter \"",
                            name, "\" (0 ms .. 2147483647 ms)"));
  }
  return static_cast<int64_t>(ms);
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

duckdb::Value GetGlobalSetting(const duckdb::RuntimeConfig& config,
                               std::string_view name) {
  return config.user_settings.Get(duckdb::Settings::IndexOf(name)).value;
}

namespace {

CreateroleSelfGrant ParseCreateroleSelfGrant(std::string_view text) {
  CreateroleSelfGrant result;
  if (text.empty()) {
    return result;
  }
  for (const auto option : absl::StrSplit(text, ',')) {
    const auto keyword =
      absl::AsciiStrToLower(absl::StripAsciiWhitespace(option));
    if (keyword == "set") {
      result.set = true;
    } else if (keyword == "inherit") {
      result.inherit = true;
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"createrole_self_grant\": \"",
                text, "\""),
        ERR_DETAIL(keyword.empty() ? std::string{"List syntax is invalid."}
                                   : absl::StrCat("Unrecognized key word: \"",
                                                  keyword, "\".")));
    }
  }
  return result;
}

}  // namespace

CreateroleSelfGrant GetCreateroleSelfGrant(duckdb::ClientContext& context) {
  return ParseCreateroleSelfGrant(
    duckdb::Settings::Get<"createrole_self_grant", std::string>(context));
}

duckdb::ReplicationRole GetReplicationRole(duckdb::ClientContext& context) {
  return duckdb::Settings::Get<"session_replication_role",
                               duckdb::ReplicationRole>(context);
}

using duckdb::LogicalTypeId;

namespace {

using SetVariableCallback = void (*)(duckdb::ClientContext& context,
                                     duckdb::SetScope scope,
                                     duckdb::Value& value);
using ResetVariableCallback = void (*)(duckdb::ClientContext& context,
                                       duckdb::SetScope scope);

struct VariableDescription {
  duckdb::SettingAccess access;
  LogicalTypeId type;
  duckdb::SetScope scope = duckdb::SetScope::AUTOMATIC;
  // The callback acts on the session or the server, or reads an object that can
  // still be created before the value is set
  bool only_when_set = false;
  std::string_view description;
  duckdb::Value (*default_value)() = nullptr;
  SetVariableCallback set_callback = nullptr;
  ResetVariableCallback reset_callback = nullptr;
  uint64_t (*number)(std::string_view name,
                     const duckdb::Value& value) = nullptr;
};

struct NamedVariable {
  std::string_view name;
  VariableDescription variable;
};

template<irs::utils::detail::FixedString Name>
void RejectZero(duckdb::ClientContext&, duckdb::SetScope,
                duckdb::Value& value) {
  if (value.GetValue<uint64_t>() == 0) {
    duckdb::Settings::ThrowInvalidValue(std::string_view{Name},
                                        value.ToString());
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

constexpr uint32_t kMaxCompactionThreads = 1024;

void CompactionThreads(duckdb::ClientContext&, duckdb::SetScope,
                       duckdb::Value& value) {
  const auto threads = value.GetValue<uint32_t>();
  if (threads > kMaxCompactionThreads) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(threads,
                            " is outside the valid range for parameter "
                            "\"compaction_threads\" (0 .. ",
                            kMaxCompactionThreads, ")"));
  }
}

template<irs::utils::detail::FixedString Name, int32_t Least,
         int32_t Most = std::numeric_limits<int32_t>::max()>
void InRange(duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
  const auto number = value.GetValue<int32_t>();
  if (number < Least || number > Most) {
    duckdb::Settings::ThrowInvalidValue(std::string_view{Name},
                                        value.ToString());
  }
}

template<irs::utils::detail::FixedString Name>
void PositiveOrMinusOne(duckdb::ClientContext&, duckdb::SetScope,
                        duckdb::Value& value) {
  const auto n = value.GetValue<int32_t>();
  if (n == 0 || n < -1) {
    duckdb::Settings::ThrowInvalidValue(std::string_view{Name},
                                        value.ToString());
  }
}

void RequireOneOf(std::string_view name,
                  std::span<const std::string_view> values,
                  duckdb::Value& value) {
  const auto text = value.ToString();
  const auto chosen = absl::c_find_if(values, [&](std::string_view candidate) {
    return absl::EqualsIgnoreCase(text, candidate);
  });
  if (chosen != values.end()) {
    value = duckdb::Value{absl::AsciiStrToLower(*chosen)};
    return;
  }
  duckdb::Settings::ThrowNotOneOf(name, text, values);
}

template<typename E, irs::utils::detail::FixedString Name>
void OneOfEnum(duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
  RequireOneOf(std::string_view{Name}, magic_enum::enum_names<E>(), value);
}

void ClientMinMessages(duckdb::ClientContext&, duckdb::SetScope,
                       duckdb::Value& value) {
  static constexpr auto kListed = [] {
    constexpr auto kLevels = magic_enum::enum_names<MessageLevel>();
    std::array<std::string_view, kLevels.size() - 1> listed;
    absl::c_copy_if(kLevels, listed.begin(),
                    [](std::string_view level) { return level != "Info"; });
    return listed;
  }();
  const auto text = value.ToString();
  if (absl::EqualsIgnoreCase(text, "debug")) {
    value = duckdb::Value{"debug2"};
  } else if (absl::EqualsIgnoreCase(text, "info")) {
    value = duckdb::Value{"info"};
  } else {
    RequireOneOf("client_min_messages", kListed, value);
  }
}

template<irs::utils::detail::FixedString Name>
void NoOverwrite(duckdb::ClientContext& ctx, duckdb::SetScope,
                 duckdb::Value& value) {
  constexpr std::string_view kName{Name};
  duckdb::Value current;
  if (!ConnectionContext::Get(ctx).TryGetCurrentSetting(kName, current)) {
    return;
  }
  const auto is = [&](const duckdb::Value& known) {
    return known.type().id() == duckdb::LogicalTypeId::VARCHAR &&
               value.type().id() == duckdb::LogicalTypeId::VARCHAR &&
               !known.IsNull() && !value.IsNull()
             ? absl::EqualsIgnoreCase(duckdb::StringValue::Get(known),
                                      duckdb::StringValue::Get(value))
             : duckdb::Value::NotDistinctFrom(known, value);
  };
  if (is(current) ||
      is(duckdb::RuntimeConfig::GetOptionByName(kName)->initial.value)) {
    return;
  }
  ConnectionContext::Get(ctx).AddNotice(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_WARNING),
    ERR_MSG(
      "parameter \"", kName,
      "\" is accepted for compatibility but is not enforced by serened")));
}

uint64_t ParseMaxWalSize(const std::string& text) {
  uint64_t bytes = 0;
  try {
    bytes = duckdb::RuntimeConfig::ParseMemoryLimit(text);
  } catch (const duckdb::Exception&) {
  }
  if (bytes == 0) {
    duckdb::Settings::ThrowInvalidValue(kMaxWalSizeSetting, text);
  }
  return bytes;
}

uint64_t DurationNumber(std::string_view name, const duckdb::Value& value) {
  return static_cast<uint64_t>(
    ParseDurationMillis(name, duckdb::StringValue::Get(value), 1));
}

void SetObjectCacheSize(const duckdb::Value& value) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  if (const auto bytes = value.GetValue<uint64_t>(); bytes != 0) {
    cache.SetMaxMemory(bytes);
    return;
  }
  cache.SetAutomaticMaxMemory(duckdb::BufferPool::Get().GetMaxMemory());
}

template<irs::utils::detail::FixedString Name, int64_t UnitlessMs>
void SetServerDuration(duckdb::ClientContext&, duckdb::SetScope,
                       duckdb::Value& value) {
  constexpr std::string_view kName{Name};
  value = duckdb::Value{FormatDuration(ParseDurationMillis(
    kName, value.ToString(), static_cast<double>(UnitlessMs)))};
}

void SetCreateroleSelfGrant(duckdb::ClientContext&, duckdb::SetScope,
                            duckdb::Value& value) {
  ParseCreateroleSelfGrant(value.ToString());
}

const catalog::Object& RoleNamed(duckdb::ClientContext& ctx,
                                 std::string_view name) {
  const duckdb::QualifiedName written{duckdb::Identifier{name}};
  return catalog::SessionLookup(ctx).Get(catalog::NameSet::Roles,
                                         {.name = written});
}

void SetDefaultTablespace(duckdb::ClientContext& ctx, duckdb::SetScope,
                          duckdb::Value& value) {
  const auto name = value.ToString();
  if (name.empty()) {
    return;
  }
  const duckdb::QualifiedName written{duckdb::Identifier{name}};
  if (!catalog::SessionLookup(ctx).Find(catalog::NameSet::Tablespaces,
                                        {.name = written})) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for parameter "
                            "\"default_tablespace\": \"",
                            name, "\""),
                    ERR_DETAIL("Tablespace \"", name, "\" does not exist."));
  }
}

void SetJwtClaims(duckdb::ClientContext& ctx, duckdb::SetScope,
                  duckdb::Value& value) {
  const auto claims = ConnectionContext::Get(ctx).LoginClaims();
  if (!claims.empty() && value.ToString() != claims) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
      ERR_MSG("parameter \"request.jwt.claims\" cannot be changed"));
  }
}

void SetRoleCallback(duckdb::ClientContext& ctx, duckdb::SetScope,
                     duckdb::Value& value) {
  const auto name = value.ToString();
  auto& conn = ConnectionContext::Get(ctx);
  if (name.empty() || name == "none") {
    conn.ChooseRole(0);
    value = duckdb::Value{"none"};
    return;
  }
  const auto& role = RoleNamed(ctx, name);
  if (!catalog::Check(ConnectionContext::Get(ctx).View(),
                      ConnectionContext::Get(ctx).Role(
                        ConnectionContext::Get(ctx).Session().SessionRole()),
                      role, catalog::AclMode::SetRole)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied to set role \"", name, "\""));
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_set_role");
  conn.ChooseRole(role.header.oid);
}

void SetSessionAuthCallback(duckdb::ClientContext& ctx, duckdb::SetScope,
                            duckdb::Value& value) {
  const auto name = value.ToString();
  auto& conn = ConnectionContext::Get(ctx);
  const auto role = RoleNamed(ctx, name).header.oid;
  if (const auto login = ConnectionContext::Get(ctx).Session().LoggedIn().role;
      role != login) {
    catalog::Check(ConnectionContext::Get(ctx).Role(login),
                   catalog::StatementRule::SetSessionAuthorization)
      .Require(name);
  }
  conn.SetSessionRole(role);
  conn.SetSetting("role", "none");
}

void ResetSessionAuthCallback(duckdb::ClientContext& ctx,
                              duckdb::SetScope scope) {
  ConnectionContext::Get(ctx).SetSessionRole(
    ConnectionContext::Get(ctx).Session().LoggedIn().role);
  SessionSettings::Reset(ctx, "role", scope);
}

void SetClientEncoding(duckdb::ClientContext&, duckdb::SetScope,
                       duckdb::Value& value) {
  const auto given = value.ToString();
  std::string name;
  absl::c_copy_if(given, std::back_inserter(name), absl::ascii_isalnum);
  if (!absl::EqualsIgnoreCase(name, "utf8") &&
      !absl::EqualsIgnoreCase(name, "unicode")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                    ERR_MSG("parameter \"client_encoding\" cannot be changed "
                            "from \"UTF8\" to \"",
                            given, "\""));
  }
  value = duckdb::Value{"UTF8"};
}

void CheckTimeZone(duckdb::ClientContext&, duckdb::SetScope,
                   duckdb::Value& value) {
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
    constexpr double kDay =
      duckdb::Interval::HOURS_PER_DAY * duckdb::Interval::MINS_PER_HOUR;
    const double exact = hours * duckdb::Interval::MINS_PER_HOUR;
    if (!(exact > -kDay && exact < kDay)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid value for parameter \"TimeZone\": \"", raw, "\""),
        ERR_DETAIL("UTC timezone offset is out of range."));
    }
    const auto minutes = std::lround(exact);
    zone = duckdb::datetime::TimeZone::FixedOffsetId(
      static_cast<int32_t>(minutes * duckdb::Interval::SECS_PER_MINUTE));
  } else {
    zone = raw;
  }
  std::string error;
  if (!duckdb::ICUHelpers::GetTimeZone(zone, &error)) {
    duckdb::Settings::ThrowInvalidValue("TimeZone", raw);
  }
  value = duckdb::Value{std::move(zone)};
}

void CheckDateStyle(duckdb::ClientContext&, duckdb::SetScope,
                    duckdb::Value& value) {
  const std::string raw = value.ToString();
  for (std::string_view field : absl::StrSplit(raw, ',', absl::SkipEmpty())) {
    const auto token = absl::AsciiStrToUpper(absl::StripAsciiWhitespace(field));
    static constexpr std::string_view kKnown[] = {
      "ISO", "SQL", "POSTGRES", "GERMAN", "YMD", "DMY", "MDY", "US", "DEFAULT"};
    const bool ok =
      absl::StartsWith(token, "EURO") || absl::StartsWith(token, "NONEURO") ||
      absl::c_any_of(kKnown, [&](std::string_view k) { return k == token; });
    if (!ok) {
      duckdb::Settings::ThrowInvalidValue("DateStyle", raw);
    }
  }
}

void CheckIntervalStyle(duckdb::ClientContext&, duckdb::SetScope,
                        duckdb::Value& value) {
  const auto token = absl::AsciiStrToUpper(value.ToString());
  if (token != "POSTGRES" && token != "POSTGRES_VERBOSE" &&
      token != "SQL_STANDARD" && token != "ISO_8601") {
    duckdb::Settings::ThrowInvalidValue("IntervalStyle", value.ToString());
  }
}

void CheckApplicationName(duckdb::ClientContext&, duckdb::SetScope,
                          duckdb::Value& value) {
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

void CheckDefaultSecret(duckdb::ClientContext& context, duckdb::SetScope scope,
                        duckdb::Value& value) {
  const auto& name = duckdb::StringValue::Get(value);
  if (scope == duckdb::SetScope::GLOBAL && !name.empty()) {
    catalog::GetSecretByName(context, catalog::SecretsOf::InstanceOnly, name);
  }
}

constexpr duckdb::SettingAccess kUserSetting{duckdb::SettingContext::USER};
constexpr duckdb::SettingAccess kSuperuserSetting{
  duckdb::SettingContext::SUPERUSER};
constexpr duckdb::SettingAccess kSessionIdentitySetting{
  duckdb::SettingContext::USER, false, true, true};
constexpr duckdb::SettingAccess kInternalSetting{
  duckdb::SettingContext::INTERNAL};
constexpr duckdb::SettingAccess kHiddenInternalSetting{
  duckdb::SettingContext::INTERNAL, false, true};
constexpr duckdb::SettingAccess kSuperuserReadInternalSetting{
  duckdb::SettingContext::INTERNAL, true};
constexpr duckdb::SettingAccess kSecretSetting{
  .context = duckdb::SettingContext::SUPERUSER, .secret = true};
[[maybe_unused]] constexpr duckdb::SettingAccess kHiddenSetting{
  duckdb::SettingContext::SUPERUSER, false, true};

constexpr NamedVariable kSettings[] = {
  {
    "sdb_ai_text_default_secret",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Name of the openai secret used by ai_generate, ai_classify, "
        "ai_classify_labels, ai_extract, ai_filter, ai_translate, ai_redact, "
        "ai_score, ai_rerank, ai_agg and ai_summarize_agg when the call does "
        "not pass secret_name. Default: '' (no default).",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback = CheckDefaultSecret,
    },
  },
  {
    "sdb_ai_embedding_default_secret",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Name of the openai secret used by ai_embed and ai_similarity when "
        "the call does not pass secret_name. Default: '' (no default).",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback = CheckDefaultSecret,
    },
  },
  {
    "sdb_ai_system_one_default_secret",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Name of the typesafe secret used by ai_system_one when the call does "
        "not pass secret_name. Default: '' (no default).",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback = CheckDefaultSecret,
    },
  },
  {
    "sdb_ai_throw_on_error",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When true, a row whose AI function request fails fails the query; "
        "when false, that row returns NULL. Authentication, not-found, "
        "validation (422) and exhausted-quota (429 insufficient_quota) errors "
        "always fail the query. Default: true.",
      .default_value = [] { return duckdb::Value::BOOLEAN(true); },
    },
  },
  {
    "sdb_ai_throw_on_quota_exceeded",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When true, exceeding sdb_ai_max_api_calls_per_query or "
        "sdb_ai_max_output_tokens_per_query fails the query; when false, the "
        "remaining rows return NULL. Default: true.",
      .default_value = [] { return duckdb::Value::BOOLEAN(true); },
    },
  },
  {
    "sdb_ai_max_api_calls_per_query",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Maximum number of AI provider requests a single query may send. "
        "0 = unlimited. Default: 0.",
      .default_value = [] { return duckdb::Value::UINTEGER(0); },
    },
  },
  {
    "sdb_ai_max_output_tokens_per_query",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Maximum number of output tokens, as reported by the provider, a "
        "single query may consume; checked before each request, so requests "
        "already in flight may exceed it. 0 = unlimited. Default: 0.",
      .default_value = [] { return duckdb::Value::UINTEGER(0); },
    },
  },
  {
    "sdb_ai_max_retries",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "How many times an AI provider request is retried after a connection "
        "error or HTTP 408, 429, 5xx or 529. Default: 3.",
      .default_value = [] { return duckdb::Value::UINTEGER(3); },
    },
  },
  {
    "sdb_ai_retry_initial_delay_ms",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Delay before the first AI provider retry, in milliseconds; each "
        "further retry doubles it, up to 60 seconds. A Retry-After response "
        "header overrides it, up to 60 "
        "seconds. Default: 500.",
      .default_value = [] { return duckdb::Value::UINTEGER(500); },
    },
  },
  {
    "sdb_ai_request_timeout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Timeout of a single AI provider request, in seconds. Default: 120.",
      .default_value = [] { return duckdb::Value::UINTEGER(120); },
      .set_callback = RejectZero<"sdb_ai_request_timeout">,
    },
  },
  {
    "sdb_ai_max_concurrent_requests",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Maximum number of AI provider requests a query has in flight, across "
        "all of its AI calls and threads. Requests are sent by async tasks "
        "(async_threads) and by the threads that evaluate the calls. "
        "Default: 16.",
      .default_value = [] { return duckdb::Value::UINTEGER(16); },
      .set_callback = RejectZero<"sdb_ai_max_concurrent_requests">,
    },
  },
  {
    "sdb_ai_embedding_max_batch_size",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Maximum number of texts ai_embed and ai_similarity send in one "
        "embeddings request. Default: 100.",
      .default_value = [] { return duckdb::Value::UINTEGER(100); },
      .set_callback = RejectZero<"sdb_ai_embedding_max_batch_size">,
    },
  },
  {
    "sdb_ai_allow_insecure_endpoint",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When false, AI functions refuse a secret whose base_url sends "
        "requests over plain http:// to a host other than localhost, "
        "127.0.0.0/8 or ::1, because the prompts and the API key would "
        "travel unencrypted. Default: false.",
      .default_value = [] { return duckdb::Value::BOOLEAN(false); },
    },
  },
  {
    "extra_float_digits",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Sets the number of digits displayed for floating-point values.",
      .default_value = [] { return duckdb::Value{"1"}; },
      .set_callback = InRange<"extra_float_digits", -15, 3>,
    },
  },
  {
    "bytea_output",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Sets the output format for bytea.",
      .default_value = [] { return duckdb::Value{"hex"}; },
      .set_callback = OneOfEnum<irs::pg::ByteaOutput, "bytea_output">,
      .number = duckdb::SettingNumber<irs::pg::ByteaOutput>,
    },
  },
  {
    "xmloption",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Sets whether XML data in implicit parsing and serialization "
        "operations is to be considered as documents or content fragments.",
      .default_value = [] { return duckdb::Value{"content"}; },
      .set_callback = OneOfEnum<irs::pg::XmlOption, "xmloption">,
      .number = duckdb::SettingNumber<irs::pg::XmlOption>,
    },
  },
  {
    "hba",
    {
      .access = kSecretSetting,
      .type = LogicalTypeId::VARCHAR,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Host-based authentication ruleset (pg_hba.conf syntax) as a single "
        "string: one rule per line, first match wins, applied to connections "
        "opened after the SET. An un-removable local + loopback rule for the "
        "bootstrap superuser is force-prepended so a bad ruleset cannot lock "
        "you out; it asks for the superuser's password once it has one. An "
        "empty value restores the default (SCRAM for every role). "
        "Server-global.",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          if (const auto error =
                network::pg::hba::SetHbaFromTextString(value.ToString());
              !error.empty()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid hba ruleset: ", error));
          }
        },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          if (const auto error = network::pg::hba::SetHbaFromTextString("");
              !error.empty()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG(error));
          }
        },
    },
  },
  {
    "sdb_ident",
    {
      .access = kSecretSetting,
      .type = LogicalTypeId::VARCHAR,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "User name maps (pg_ident.conf syntax) as a single string: one "
        "\"map system-user role\" line per mapping, used by the map= option "
        "of ident, peer, cert, oauth and jwt rules in hba; applied to "
        "connections opened after the SET. Empty means no maps. "
        "Server-global.",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          if (const auto error =
                network::pg::hba::SetIdentFromTextString(value.ToString());
              !error.empty()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid ident map: ", error));
          }
        },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          if (const auto error = network::pg::hba::SetIdentFromTextString("");
              !error.empty()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG(error));
          }
        },
    },
  },
#ifdef SDB_FAULT_INJECTION
  {
    "sdb_faults",
    {
      .access = kHiddenSetting,
      .type = LogicalTypeId::VARCHAR,
      // SESSION scope, though the registry behind it is process-global: it
      // is the only scope that works. GLOBAL is refused inside a
      // transaction, and every crash-recovery test arms its fault inside an
      // uncommitted txn; LOCAL would promise a rollback the registry cannot
      // give. PG's PGC_SUSET developer knobs are declared the same way --
      // session-scoped and superuser-gated -- and the gate is what makes the
      // mismatch safe: only a superuser can reach the global registry.
      .scope = duckdb::SetScope::SESSION,
      .only_when_set = true,
      .description =
        "Fault injection control. SET sdb_faults = 'name' to add a failure "
        "point, SET sdb_faults = 'name=value' to add one with a value in "
        "place of its earlier value, SET sdb_faults = '-name' to remove one, "
        "RESET sdb_faults to clear all and release parked threads. Superuser "
        "only: the "
        "failure-point registry is "
        "process-global, so an armed point fires for every session.",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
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
      .reset_callback = [](duckdb::ClientContext&,
                           duckdb::SetScope) { duckdb::FaultPoints::Clear(); },
    },
  },
#endif
#ifdef DEBUG
  {
    "debug_verification",
    {
      .access = kHiddenSetting,
      .type = LogicalTypeId::BOOLEAN,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Toggle the engine's debug Verify() calls. SET debug_verification = "
        "false to disable verification projections in EXPLAIN and speed "
        "up tests in debug builds. Default: false.",
      .default_value = [] { return duckdb::Value::BOOLEAN(false); },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          duckdb::g_debug_verify_enabled.store(value.GetValue<bool>(),
                                               std::memory_order_relaxed);
        },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          duckdb::g_debug_verify_enabled.store(false,
                                               std::memory_order_relaxed);
        },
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
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Number of IVF cluster lists each segment scans per vector-similarity "
        "query. Higher values improve recall at the cost of latency. A value "
        "is used as written. -1 (the default) lets the engine choose per "
        "segment: 1.3 * log10(max(LIMIT, 10)) * sqrt(lists), where lists is "
        "the segment's rows over the index's posting size, so the lists "
        "scanned grow with the LIMIT and the segment size.",
      .default_value = [] { return duckdb::Value::INTEGER(-1); },
      .set_callback = PositiveOrMinusOne<"sdb_ivf_search_nprobe">,
    },
  },
  {
    "sdb_maxsim_overfetch",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "How many index entries each query vector of a maxsim() search keeps, "
        "as a multiple of the LIMIT. Rows reached by no kept entry are not "
        "candidates, so a larger value raises recall at the cost of latency.",
      .default_value = [] { return duckdb::Value::UINTEGER(10); },
      .set_callback = RejectZero<"sdb_maxsim_overfetch">,
    },
  },
  {
    "sdb_ivf_max_search_fanout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Upper bound on the beam of the descent through a multi-level IVF "
        "centroid tree, where each level keeps the beam\'s worth of its "
        "nearest centroids and scores only their children. The beam follows "
        "sdb_ivf_search_nprobe as the query resolves it; a narrower one "
        "scores fewer centroids at some recall cost. Applied after "
        "sdb_ivf_min_search_fanout. -1 (the default) leaves the beam "
        "unbounded.",
      .default_value = [] { return duckdb::Value::INTEGER(-1); },
      .set_callback = PositiveOrMinusOne<"sdb_ivf_max_search_fanout">,
    },
  },
  {
    "sdb_ivf_min_search_fanout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Lower bound on the beam of the descent through a multi-level IVF "
        "centroid tree, where each level keeps the beam\'s worth of its "
        "nearest centroids and scores only their children. The beam follows "
        "sdb_ivf_search_nprobe as the query resolves it; a wider one reaches "
        "clusters a narrow descent misses, and one as wide as the segment\'s "
        "list count makes the descent exact. -1 (the default) leaves the "
        "beam unbounded.",
      .default_value = [] { return duckdb::Value::INTEGER(-1); },
      .set_callback = PositiveOrMinusOne<"sdb_ivf_min_search_fanout">,
    },
  },
  {
    "sdb_hnsw_ef_search",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Search-time beam width (ef) of each segment's HNSW search. Higher "
        "values improve recall at the cost of latency. A value is used as "
        "written, floored only at what a segment must return for the query's "
        "LIMIT. -1 (the default) lets the engine choose: the index's "
        "ef_construction or the LIMIT, whichever is larger, so an untuned "
        "query keeps its recall at any LIMIT. With a quantized index every "
        "hit of the beam is rescored exactly.",
      .default_value = [] { return duckdb::Value::INTEGER(-1); },
      .set_callback = PositiveOrMinusOne<"sdb_hnsw_ef_search">,
    },
  },
  {
    "sdb_hnsw_filter_mode",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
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
      .default_value = [] { return duckdb::Value{"auto"}; },
      .set_callback = OneOfEnum<irs::HnswFilterMode, "sdb_hnsw_filter_mode">,
      .number = duckdb::SettingNumber<irs::HnswFilterMode>,
    },
  },
  {
    "sdb_hnsw_column_filter",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "How an HNSW graph walk answers a predicate the columnstore can "
        "evaluate: 'fold' evaluates one only the columnstore answers over the "
        "whole segment before the walk, and takes one the index answers from "
        "the index; 'read' reads the columns of each row the walk reaches, "
        "including for predicates the index answers; 'auto' reads while the "
        "walk is expected to reach few enough rows for that to cost less than "
        "the fold, or than the index where the index answers the predicate, "
        "weighing what one read costs in the columns' encodings. Default "
        "'auto'.",
      .default_value = [] { return duckdb::Value{"auto"}; },
      .set_callback =
        OneOfEnum<irs::HnswColumnFilter, "sdb_hnsw_column_filter">,
      .number = duckdb::SettingNumber<irs::HnswColumnFilter>,
    },
  },
  {
    "sdb_rendering",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "The text form of the values in query results sent as text: "
        "'postgres' writes them as PostgreSQL does (arrays as {1,2}, booleans "
        "as t and f), 'duckdb' as DuckDB's casts to VARCHAR do ([1, 2], true "
        "and false). COPY takes its RENDERING option instead. Default "
        "'postgres'.",
      .default_value = [] { return duckdb::Value{"postgres"}; },
      .set_callback = OneOfEnum<Rendering, "sdb_rendering">,
      .number = duckdb::SettingNumber<Rendering>,
    },
  },
  {
    "sdb_ann_force_exact",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When true, a vector search (ORDER BY <distance> LIMIT k, or a "
        "distance "
        "range) returns the exact answer instead of walking the ANN index, "
        "split across the "
        "scan's workers. Every row with a vector is considered; where an hnsw "
        "index stores 8-bit codes, a row's stored vector is read only if its "
        "code leaves it a chance at the top k. Default false, which leaves the "
        "choice to the engine.",
      .default_value = [] { return duckdb::Value::BOOLEAN(false); },
    },
  },
  {
    "sdb_ivf_sample_factor",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::DOUBLE,
      .description =
        "Fraction of rows used to train the IVF centroid tree "
        "(sample_size = sample_factor * N), captured into the index config at "
        "CREATE INDEX. Any value in (0, 1]. Default 0.2.",
      .default_value = [] { return duckdb::Value::DOUBLE(0.2); },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto f = value.GetValue<double>();
          if (f <= 0.0 || f > 1.0) {
            duckdb::Settings::ThrowInvalidValue("sdb_ivf_sample_factor",
                                                value.ToString());
          }
        },
    },
  },
  {
    "sdb_ivf_posting_size",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Target IVF posting-list size (leaf cap t), captured into the index "
        "config at CREATE INDEX. Smaller values force deeper multi-level "
        "centroid trees (useful for testing). Default 1024.",
      .default_value = [] { return duckdb::Value::INTEGER(1024); },
      .set_callback = InRange<"sdb_ivf_posting_size", 1>,
    },
  },
  {
    "sdb_ann_rescore_width",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::DOUBLE,
      .description =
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
      .default_value = [] { return duckdb::Value::DOUBLE(-1); },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          auto n = value.GetValue<double>();
          if (!std::isfinite(n) || (n < 0.0 && n != -1.0)) {
            duckdb::Settings::ThrowInvalidValue("sdb_ann_rescore_width",
                                                value.ToString());
          }
        },
    },
  },
  {
    "sdb_levenshtein_max_terms",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "The maximum number of dictionary terms a fuzzy predicate "
        "(`ts_levenshtein`) expands to per index segment. Terms closest to the "
        "query survive; the rest neither match nor contribute to scoring. "
        "Higher values improve recall on wide expansions at the cost of "
        "per-query work. 0 removes the cap, so every term within the edit "
        "distance matches. Default 50.",
      .default_value = [] { return duckdb::Value::INTEGER(50); },
      .set_callback = InRange<"sdb_levenshtein_max_terms", 0>,
    },
  },
  {
    "sdb_pattern_cache_size",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UBIGINT,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Bytes of compiled search patterns (`ts_regexp`, `ts_like`, LIKE and "
        "fused alternations over an inverted index) kept across queries, so "
        "a pattern is compiled once per server rather than once per query. "
        "The least recently used patterns are dropped first; a pattern in use "
        "by a running query stays alive until it finishes. 0, the default, "
        "keeps nothing: a pattern is compiled again once no running query uses "
        "it. Server-global.",
      .default_value =
        [] {
          return duckdb::Value::UBIGINT(irs::PatternCache::kDefaultCapacity);
        },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          irs::PatternCache::Instance().SetCapacity(value.GetValue<uint64_t>());
        },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          irs::PatternCache::Instance().SetCapacity(
            irs::PatternCache::kDefaultCapacity);
        },
    },
  },
  {
    kMaxWalSizeSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Size of the write-ahead log (WAL) written since the last snapshot at "
        "which the server writes a new snapshot and removes the WAL files it "
        "covers, such as '1GB' or '64MB'. Bounds the WAL on disk and the part "
        "of it a restart replays. Default '1GB'. Server-global.",
      .default_value = [] { return duckdb::Value{"1GB"}; },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          catalog::Transactions::Get().SetMaxLogBytes(
            ParseMaxWalSize(value.ToString()));
        },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          catalog::Transactions::Get().SetMaxLogBytes(
            catalog::Transactions::kDefaultMaxLogBytes);
        },
    },
  },
  {
    "sdb_job_history_size",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UBIGINT,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Number of recent job runs, across all jobs, that sdb_job_runs() "
        "returns; the oldest run is dropped first. 0 keeps none. Default "
        "1024. Server-global.",
      .default_value =
        [] { return duckdb::Value::UBIGINT(utils::kDefaultRunHistorySize); },
    },
  },
  {
    "sdb_reindex_history_size",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UBIGINT,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Number of recent REINDEX passes, across all indexes, that "
        "sdb_reindex_runs() returns; the oldest pass is dropped first. 0 keeps "
        "none. Default 1024. Server-global.",
      .default_value =
        [] { return duckdb::Value::UBIGINT(utils::kDefaultRunHistorySize); },
    },
  },
  {
    "sdb_job_max_depth",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UINTEGER,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Maximum number of job runs in one chain of EXECUTE JOB calls, where "
        "a job's body executes another job; a run that would go deeper fails. "
        "Default 16. Server-global.",
      .default_value = [] { return duckdb::Value::UINTEGER(16); },
    },
  },
  {
    "sdb_stack_trace_timeout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "How long sdb_stack_trace() waits for each thread to report its "
        "stack, in milliseconds, from 1 to 10000; a thread that does not "
        "report in time is returned with no frames. Default: 100.",
      .default_value = [] { return duckdb::Value::UINTEGER(100); },
      .set_callback = StackTraceTimeout,
    },
  },
  {
    "sdb_disable_top_k_optimization",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When true, the optimizer skips pulling `ORDER BY <scorer>(...) DESC "
        "LIMIT k` into the inverted-index scan, so block-max score pruning "
        "never engages. Default: false (optimization on).",
      .default_value = [] { return duckdb::Value::BOOLEAN(false); },
    },
  },
  {
    "sdb_index_profile_nodes",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When true, a profiled inverted-index scan also times the nested "
        "parts of its execution plans, at a cost per document. Default: "
        "false.",
      .default_value = [] { return duckdb::Value::BOOLEAN(false); },
    },
  },
  {
    "sdb_lookup_join_source_hop",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "When true, a LOOKUP_JOIN over an inverted index that returns only "
        "source columns reads the row keys from the index in one LOOKUP_JOIN "
        "and the source columns in a second one. Default: false.",
      .default_value = [] { return duckdb::Value::BOOLEAN(false); },
    },
  },
  {
    "sdb_compact_target_segments",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "How many segments VACUUM (COMPACT_*) leaves in a table. 0 or "
        "1 (default) merges every segment into one; a larger N splits the "
        "segments into N disjoint groups, merges each group into one segment "
        "and stops there, so no single merge holds the whole table. A table "
        "with N segments or fewer is left as it is. Default 1.",
      .default_value = [] { return duckdb::Value::UINTEGER(1); },
    },
  },
  {
    kRowGroupSizeSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Default columnstore row-group size for newly created tables and "
        "inverted indexes over views. Their WITH (row_group_size = ...) "
        "overrides it. Reads from existing ones are unaffected. Default: "
        "122'880.",
      .default_value =
        [] { return duckdb::Value::UINTEGER(duckdb::DEFAULT_ROW_GROUP_SIZE); },
      .set_callback =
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
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Periodic reindex interval (ms) for newly created VIEW-backed "
        "inverted indexes: a non-zero value creates a job named after the "
        "index that runs the ordinary REINDEX road (up_to_date / delta / "
        "rebuild) as the index owner, AFTER the interval. Per-index "
        "WITH (reindex_interval = ...) overrides; ALTER INDEX SET "
        "retunes, creates or drops the job. 0 disables it. Hint-less iceberg "
        "sources refresh from the background only when the GLOBAL "
        "unsafe_enable_version_guessing is set. Default: 0.",
      .default_value = [] { return duckdb::Value::UINTEGER(0); },
    },
  },
  {
    kCompactionIntervalSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Background compaction interval (ms) for newly created tables and "
        "inverted indexes over views. Their WITH (compaction_interval = ...) "
        "overrides it, ALTER TABLE / ALTER INDEX ... SET changes it later. 0 "
        "disables background compaction; VACUUM (COMPACT_*) still merges on "
        "demand. Default: 1000.",
      .default_value = [] { return duckdb::Value::UINTEGER(1000); },
    },
  },
  {
    kSearchBackfillGroupBytesSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UBIGINT,
      .description =
        "Bytes of existing segments a CREATE INDEX on a table rewrites "
        "before swapping them in and moving on. Bounds the build's peak disk "
        "(~2x one group) and the length of each publish; a value above the "
        "table's size means a single swap. 0 = no limit (one swap for the "
        "whole table). Default 1073741824 (1GB).",
      .default_value = [] { return duckdb::Value::UBIGINT(uint64_t{1} << 30); },
    },
  },
  {
    kObjectCacheSizeSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UBIGINT,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Bytes all databases share for cached objects such as decoded "
        "columnstore dictionaries and idle tokenizers. The least recently "
        "used objects leave first. The default 0 uses an eighth of "
        "memory_limit, at least 256 MB. Only a superuser may change it.",
      .default_value = [] { return duckdb::Value::UBIGINT(0); },
      .set_callback = [](duckdb::ClientContext&, duckdb::SetScope,
                         duckdb::Value& value) { SetObjectCacheSize(value); },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          SetObjectCacheSize(duckdb::Value::UBIGINT(0));
        },
    },
  },
  {
    kSegmentMemoryMaxSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UBIGINT,
      .description =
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
      .default_value =
        [] {
          return duckdb::Value::UBIGINT(
            search::StoreOptions{}.segment_memory_max);
        },
      .set_callback = SegmentMemoryMax,
    },
  },
  {
    kSegmentDocsMaxSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Document count at which the segment writer of an inverted index over "
        "a view rolls over to a new on-disk segment. The index's WITH "
        "(segment_docs_max = ...) overrides it. 0 = unlimited (memory limit "
        "governs).",
      .default_value = [] { return duckdb::Value::UINTEGER(0); },
    },
  },
  {
    kCompactionMaxSegmentsSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UINTEGER,
      .description =
        "Maximum segments of a table or of an inverted index over a view "
        "merged by one background compaction. Their WITH "
        "(compaction_max_segments = ...) overrides it. Default 10.",
      .default_value =
        [] {
          return duckdb::Value::UINTEGER(
            search::StoreOptions{}.compaction_max_segments);
        },
      .set_callback = RejectZero<"compaction_max_segments">,
    },
  },
  {
    kCompactionThreadsSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UINTEGER,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Caps the threads each background merge of a table or of an inverted "
        "index over a view runs on: background compaction and the writes of "
        "rows held in memory to disk, vector index builds included, and the "
        "snapshots of background checkpoints. More threads finish a merge "
        "sooner, fewer leave more CPU to queries. VACUUM runs on the threads "
        "of its session. 0 = half of threads, at least 1. At most 1024. "
        "Default 0. Server-global.",
      .default_value = [] { return duckdb::Value::UINTEGER(0); },
      .set_callback = CompactionThreads,
    },
  },
  {
    kCompactionMaxMergesSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UINTEGER,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Limits how much background compaction of tables and of inverted "
        "indexes over views adds to a busy server: while this many merges run "
        "at once, in any database, background compaction checks no further "
        "table. Every merge counts, but only background compaction waits: "
        "merges that VACUUM runs, the rewrite of the segment with the most "
        "deletes, and writes and merges of a table's in-memory rows start at "
        "once. Rows a write or an index build puts on disk as segments of "
        "their own are not merges and do not count. 0 = no limit. Default 0. "
        "Server-global.",
      .default_value = [] { return duckdb::Value::UINTEGER(0); },
      .set_callback = [](duckdb::ClientContext&, duckdb::SetScope,
                         duckdb::Value&) {},
    },
  },
  {
    kSdbMergesHistorySizeSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UBIGINT,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Number of recent merges, across all tables and inverted indexes over "
        "views, that sdb_merges_history returns; the oldest merge is dropped "
        "first. 0 keeps none. Default 256. Server-global.",
      .default_value = [] { return duckdb::Value::UBIGINT(256); },
    },
  },
  {
    kCompactionMaxSegmentsBytesSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UBIGINT,
      .description =
        "Byte budget of one background compaction of a table or of an "
        "inverted index over a view (the tier target size). Their WITH "
        "(compaction_max_segments_bytes = ...) overrides it. Default "
        "5368709120 (5GB).",
      .default_value =
        [] {
          return duckdb::Value::UBIGINT(
            search::StoreOptions{}.compaction_max_segments_bytes);
        },
      .set_callback = RejectZero<"compaction_max_segments_bytes">,
    },
  },
  {
    kCompactionFloorSegmentBytesSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::UBIGINT,
      .description =
        "Segments of a table or of an inverted index over a view below this "
        "size count as equal-sized for compaction candidate selection. Their "
        "WITH (compaction_floor_segment_bytes = ...) overrides it. Default "
        "2097152 (2MB).",
      .default_value =
        [] {
          return duckdb::Value::UBIGINT(
            search::StoreOptions{}.compaction_floor_segment_bytes);
        },
      .set_callback = RejectZero<"compaction_floor_segment_bytes">,
    },
  },
  {
    "client_encoding",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Sets the client's character set encoding.",
      .default_value = [] { return duckdb::Value{"UTF8"}; },
      .set_callback = SetClientEncoding,
    },
  },
  {
    "application_name",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Sets the application name to be reported in statistics and logs.",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback = CheckApplicationName,
    },
  },
  {
    "in_hot_standby",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description = "Shows whether hot standby is currently active.",
      .default_value = [] { return duckdb::Value{false}; },
    },
  },
  {
    "integer_datetimes",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description = "Shows whether datetimes are integer based.",
      .default_value = [] { return duckdb::Value{true}; },
      .set_callback = NoOverwrite<"integer_datetimes">,
    },
  },
  {
    "createrole_self_grant",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Sets whether a CREATEROLE user automatically grants the role to "
        "themselves, and with which options.",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback = SetCreateroleSelfGrant,
    },
  },
  {
    "password_encryption",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Chooses the algorithm for encrypting passwords.",
      .default_value = [] { return duckdb::Value{"scram-sha-256"}; },
      .set_callback = OneOfEnum<PasswordEncryption, "password_encryption">,
      .number = duckdb::SettingNumber<PasswordEncryption>,
    },
  },
  {
    "scram_iterations",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description = "Sets the iteration count for SCRAM secret generation.",
      .default_value = [] { return duckdb::Value{"4096"}; },
      .set_callback = NoOverwrite<"scram_iterations">,
    },
  },
  {
    "server_encoding",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Shows the server (database) character set encoding.",
      .default_value = [] { return duckdb::Value{"UTF8"}; },
    },
  },
  {
    "server_version",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Shows the server version.",
      .default_value = [] { return duckdb::Value{pg::kPgServerVersion}; },
    },
  },
  {
    "server_version_num",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::INTEGER,
      .description = "Shows the server version as an integer.",
      .default_value =
        [] { return duckdb::Value::INTEGER(pg::kPgServerVersionNum); },
    },
  },
  {
    "archive_mode",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{"off"}; },
    },
  },
  {
    "archive_command",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{""}; },
    },
  },
  {
    "checkpoint_timeout",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::INTEGER,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value::INTEGER(300); },
    },
  },
  {
    "max_parallel_workers_per_gather",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::INTEGER,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value::INTEGER(2); },
    },
  },
  {
    "standard_conforming_strings",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description = "Causes '...' strings to treat backslashes literally.",
      .default_value = [] { return duckdb::Value{true}; },
      .set_callback = NoOverwrite<"standard_conforming_strings">,
    },
  },
  {
    "client_min_messages",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Sets the message levels that are sent to the client.",
      .default_value = [] { return duckdb::Value{"notice"}; },
      .set_callback = ClientMinMessages,
      .number = duckdb::SettingNumber<MessageLevel>,
    },
  },
  {
    "lock_timeout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{"0"}; },
      .set_callback = NoOverwrite<"lock_timeout">,
    },
  },
  {
    "idle_in_transaction_session_timeout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{"0"}; },
      .set_callback = NoOverwrite<"idle_in_transaction_session_timeout">,
    },
  },
  {
    "transaction_timeout",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{"0"}; },
      .set_callback = NoOverwrite<"transaction_timeout">,
    },
  },
  {
    "check_function_bodies",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description =
        "Checks routine bodies during CREATE FUNCTION and CREATE PROCEDURE.",
      .default_value = [] { return duckdb::Value{true}; },
    },
  },
  {
    "row_security",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{true}; },
    },
  },
  {
    "default_table_access_method",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{"heap"}; },
      .set_callback = NoOverwrite<"default_table_access_method">,
    },
  },
  {
    "synchronize_seqscans",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description = "Not used. Added for PostgreSQL compatibility only.",
      .default_value = [] { return duckdb::Value{true}; },
    },
  },
  {
    kWalReceiverTimeoutSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "Terminates a logical replication worker whose publisher sent "
        "nothing for this long (milliseconds without a unit); 0 disables the "
        "timeout. Server-wide, superuser only.",
      .default_value = [] { return duckdb::Value{"1min"}; },
      .set_callback = SetServerDuration<"wal_receiver_timeout", 1>,
      .number = DurationNumber,
    },
  },
  {
    kWalReceiverStatusIntervalSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "How often a logical replication worker reports its position to the "
        "publisher (seconds without a unit); 0 disables the periodic "
        "reports. Server-wide, superuser only.",
      .default_value = [] { return duckdb::Value{"10s"}; },
      .set_callback = SetServerDuration<"wal_receiver_status_interval", 1000>,
      .number = DurationNumber,
    },
  },
  {
    kWalRetrieveRetryIntervalSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "How long a failed logical replication worker waits before it "
        "reconnects (milliseconds without a unit). Server-wide, superuser "
        "only.",
      .default_value = [] { return duckdb::Value{"5s"}; },
      .set_callback = SetServerDuration<"wal_retrieve_retry_interval", 1>,
      .number = DurationNumber,
    },
  },
  {
    kMaxSyncWorkersPerSubscriptionSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UINTEGER,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "How many tables one subscription copies at the same time during "
        "its initial synchronization. Server-wide, superuser only.",
      .default_value = [] { return duckdb::Value::UINTEGER(2); },
    },
  },
  {
    kMaxLogicalReplicationWorkersSetting,
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::UINTEGER,
      .scope = duckdb::SetScope::GLOBAL,
      .description =
        "How many logical replication workers run at once: each "
        "subscription's apply worker and each table synchronization worker "
        "takes one. Server-wide, superuser only.",
      .default_value =
        [] {
          return duckdb::Value::UINTEGER(
            replication::DefaultMaxLogicalReplicationWorkers());
        },
      .set_callback =
        [](duckdb::ClientContext&, duckdb::SetScope, duckdb::Value& value) {
          replication::WorkerSlots::Get().SetLimit(value.GetValue<uint32_t>());
        },
      .reset_callback =
        [](duckdb::ClientContext&, duckdb::SetScope) {
          replication::WorkerSlots::Get().SetLimit(
            replication::DefaultMaxLogicalReplicationWorkers());
        },
    },
  },
  {
    "session_replication_role",
    {
      .access = kSuperuserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Sets the session's behavior for triggers and rewrite rules.",
      .default_value = [] { return duckdb::Value{"origin"}; },
      .set_callback =
        OneOfEnum<duckdb::ReplicationRole, "session_replication_role">,
      .number = duckdb::SettingNumber<duckdb::ReplicationRole>,
    },
  },
  {
    "role",
    {
      .access = kSessionIdentitySetting,
      .type = LogicalTypeId::VARCHAR,
      .only_when_set = true,
      .description = "Sets the current role.",
      .default_value = [] { return duckdb::Value{"none"}; },
      .set_callback = SetRoleCallback,
    },
  },
  {
    "session_authorization",
    {
      .access = kSessionIdentitySetting,
      .type = LogicalTypeId::VARCHAR,
      .only_when_set = true,
      .description = "Sets the current session's user name.",
      .default_value =
        [] { return duckdb::Value{irs::StaticStrings::kDefaultUser}; },
      .set_callback = SetSessionAuthCallback,
      .reset_callback = ResetSessionAuthCallback,
    },
  },
  {
    "request.jwt.claims",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .only_when_set = true,
      .description =
        "The claims of the token the session logged in with, as JSON, "
        "which such a session cannot change. Other sessions may set it.",
      .default_value =
        [] { return duckdb::Value{duckdb::LogicalType::VARCHAR}; },
      .set_callback = SetJwtClaims,
    },
  },
  {
    kDefaultTablespaceSetting,
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .only_when_set = true,
      .description =
        "The tablespace tables and inverted indexes on views are created in "
        "when CREATE names none. Default: '' (the database's own "
        "tablespace).",
      .default_value = [] { return duckdb::Value{""}; },
      .set_callback = SetDefaultTablespace,
    },
  },
  {
    "is_superuser",
    {
      .access = kHiddenInternalSetting,
      .type = LogicalTypeId::BOOLEAN,
      .description = "Shows whether the current session's user is a superuser.",
      .default_value = [] { return duckdb::Value{true}; },
    },
  },
  {
    "DateStyle",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Sets the display format for date and time values.",
      .default_value = [] { return duckdb::Value{"ISO, MDY"}; },
      .set_callback = CheckDateStyle,
    },
  },
  {
    "IntervalStyle",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Sets the display format for interval values.",
      .default_value = [] { return duckdb::Value{"postgres"}; },
      .set_callback = CheckIntervalStyle,
    },
  },
  {
    "TimeZone",
    {
      .access = kUserSetting,
      .type = LogicalTypeId::VARCHAR,
      .description =
        "Sets the time zone for displaying and interpreting time stamps.",
      .default_value = [] { return duckdb::Value{"Etc/UTC"}; },
      .set_callback = CheckTimeZone,
    },
  },
  {
    "max_identifier_length",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Shows the maximum identifier length. SereneDB keeps longer "
        "identifiers in full.",
      .default_value =
        [] { return duckdb::Value::INTEGER(irs::pg::kNameDataLen - 1); },
    },
  },
  {
    "max_index_keys",
    {
      .access = kInternalSetting,
      .type = LogicalTypeId::INTEGER,
      .description =
        "Shows the maximum number of index keys. Clients read it as the bound "
        "of index and constraint key arrays, such as pg_index.indkey and "
        "pg_constraint.conkey.",
      .default_value = [] { return duckdb::Value::INTEGER(32); },
    },
  },
  {
    "data_directory",
    {
      .access = kSuperuserReadInternalSetting,
      .type = LogicalTypeId::VARCHAR,
      .description = "Shows the server directory.",
    },
  },
};

void SettingCallback(duckdb::SettingCallbackInfo& info, duckdb::Value& value) {
  static const auto kFirst = duckdb::Settings::IndexOf(kSettings[0].name);
  const auto& [name, setting] = kSettings[info.option.index - kFirst];
  if (!info.is_reset && setting.scope == duckdb::SetScope::SESSION &&
      info.scope == duckdb::SetScope::LOCAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("parameter \"", name, "\" cannot be set locally"));
  }
  if (!info.context || (info.only_checks && setting.only_when_set)) {
    return;
  }
  if (info.is_reset && setting.reset_callback) {
    setting.reset_callback(*info.context, info.scope);
  } else if (setting.set_callback) {
    setting.set_callback(*info.context, info.scope, value);
  }
}

decltype(duckdb::ConfigurationOption::number) NumberOf(
  const VariableDescription& setting) {
  if (setting.number) {
    return setting.number;
  }
  switch (setting.type) {
    case LogicalTypeId::BOOLEAN:
      return duckdb::SettingNumber<bool>;
    case LogicalTypeId::INTEGER:
      return duckdb::SettingNumber<int32_t>;
    case LogicalTypeId::UINTEGER:
      return duckdb::SettingNumber<uint32_t>;
    case LogicalTypeId::UBIGINT:
      return duckdb::SettingNumber<uint64_t>;
    case LogicalTypeId::DOUBLE:
      return duckdb::SettingNumber<double>;
    default:
      return nullptr;
  }
}

void SetAsyncThreads(duckdb::SettingCallbackInfo& info, duckdb::Value& input) {
  duckdb::AsyncThreadsSetting::OnSet(info, input);
  if (info.scope == duckdb::SetScope::GLOBAL && irs::Runtime::Find()) {
    irs::http::FitPoolCapacity(duckdb::BigIntValue::Get(input));
  }
}

}  // namespace

std::vector<duckdb::ConfigurationOption> ServerSettings() {
  auto settings = duckdb::LibrarySettings();
  settings[duckdb::AsyncThreadsSetting::SettingIndex].set_callback =
    SetAsyncThreads;
  settings.append_range(std::views::as_rvalue(duckdb::GeneratedSettings()));
  settings.reserve(settings.size() + std::size(kSettings));
  for (const auto& [name, setting] : kSettings) {
    settings.push_back({
      .name = name,
      .description = setting.description,
      .type = setting.type,
      .access = setting.access,
      .scope = setting.scope == duckdb::SetScope::GLOBAL
                 ? duckdb::SettingScopeTarget::GLOBAL_ONLY
                 : duckdb::SettingScopeTarget::LOCAL_DEFAULT,
      .no_reset_all =
        setting.access.context == duckdb::SettingContext::INTERNAL ||
        setting.access.session_identity,
      .survives_rollback = setting.scope == duckdb::SetScope::SESSION,
      .refuses_null = true,
      .initial = {.value = setting.default_value ? setting.default_value()
                                                 : duckdb::Value{}},
      .number = NumberOf(setting),
      .set_callback = SettingCallback,
    });
  }
  return settings;
}

namespace connector {

duckdb::Value ValidateSetting(duckdb::ClientContext& context,
                              std::string_view name,
                              const duckdb::Value& value) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, " setting cannot be NULL"));
  }
  if (name == kBlockSizeSetting) {
    auto result = sdb::SessionSettings::ValueOf(
      context, name, duckdb::LogicalType::UINTEGER, value);
    const auto n = result.GetValue<uint32_t>();
    if (!std::has_single_bit(n) || n < duckdb::Storage::MIN_BLOCK_ALLOC_SIZE ||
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
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
  SDB_ASSERT(option);
  auto result =
    sdb::SessionSettings::ValueOf(context, name, option->type, value);
  duckdb::SettingCallbackInfo info{
    .config = irs::Runtime::Get().Config(),
    .option = *option,
    .context = &context,
    .scope = duckdb::SetScope::AUTOMATIC,
  };
  SettingCallback(info, result);
  return result;
}

}  // namespace connector
}  // namespace sdb
