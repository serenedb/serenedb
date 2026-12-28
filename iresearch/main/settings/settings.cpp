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

#include "iresearch/main/settings.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

#include <utility>

#include "catalog/plan_uses.hpp"
#include "catalog/rights.hpp"
#include "catalog/session.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

const ConfigurationOption& StoredAs(const ConfigurationOption& option) {
  return option.to_stored ? RuntimeConfig::GetOptions()[option.stored_as]
                          : option;
}

void RefuseInBlock(ClientContext& context, std::string_view name,
                   SetScope scope, std::string_view change) {
  if (scope == SetScope::GLOBAL && context.Session().InTransactionBlock()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("parameter \"", name, "\" is global and cannot be ",
                            change, " inside a transaction"));
  }
}

bool LivesInSession(const ConfigurationOption& option) {
  return option.get_local && option.survives_rollback;
}

Value OwnValue(const ClientContext& context,
               const ConfigurationOption& option) {
  if (LivesInSession(option)) {
    return option.get_local(context);
  }
  const auto* own = context.config.user_settings.Find(option.index);
  return own ? own->value : Value{};
}

void NoteChange(ClientContext& context, const ConfigurationOption& option,
                SetScope scope) {
  if (option.survives_rollback) {
    context.Session().SettingChanged();
  } else {
    context.OnSettingChange(
      option.name, scope,
      {OwnValue(context, option),
       context.config.user_settings.IsChosen(option.index)});
  }
}

void RunCallback(ClientContext& context, const ConfigurationOption& option,
                 SetScope scope, Value& value, bool is_reset,
                 bool only_checks = false) {
  if (option.set_callback) {
    SettingCallbackInfo info{
      .config = irs::Runtime::Get().Config(),
      .option = option,
      .context = &context,
      .scope = scope,
      .is_reset = is_reset,
      .only_checks = only_checks,
    };
    option.set_callback(info, value);
  }
}

void Keep(ClientContext& context, const ConfigurationOption& option,
          SetScope scope, Value value) {
  if (option.set_local) {
    option.set_local(context, value, scope);
  }
  if (!LivesInSession(option)) {
    context.config.user_settings.Set(option.index, std::move(value));
  }
}

void Forget(ClientContext& context, const ConfigurationOption& option,
            SetScope scope) {
  if (option.reset_local) {
    option.reset_local(context, scope);
  } else if (option.set_local) {
    option.set_local(context, option.initial.value, scope);
  }
  context.config.user_settings.Clear(option.index);
}

void Store(ClientContext& context, const ConfigurationOption& option,
           SetScope scope, Value value, bool is_reset, bool chosen) {
  NoteChange(context, option, scope);
  RunCallback(context, option, scope, value, is_reset);
  Keep(context, option, scope, std::move(value));
  context.config.user_settings.Choose(option.index, chosen);
}

void StoreCustom(ClientContext& context, std::string_view name, SetScope scope,
                 const Value& value, bool chosen) {
  if (!Settings::IsCustomName(name)) {
    Settings::ThrowUnrecognized(context, name);
  }
  if (scope == SetScope::GLOBAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("parameter \"", name, "\" cannot be set globally"));
  }
  Settings::CheckLock(context, name);
  auto& settings = context.config.custom_settings;
  const auto previous = settings.find(name);
  context.OnSettingChange(
    name, scope, previous == settings.end() ? OwnSetting{} : previous->second);
  settings.insert_or_assign(
    name, OwnSetting{Value{value.IsNull() ? std::string{} : value.ToString()},
                     chosen});
}

void ResetOption(ClientContext& context, const ConfigurationOption& named,
                 SetScope scope) {
  const auto& option = StoredAs(named);
  if (scope == SetScope::GLOBAL) {
    Settings::CheckLock(context, named.name);
    irs::Runtime::Get().Config().ResetOption(option, &context);
    return;
  }
  auto& session = context.config;
  const bool is_set =
    LivesInSession(option) || session.user_settings.IsSet(option.index);
  const auto kept = session.session_defaults.find(option.index);
  const bool has_default = kept != session.session_defaults.end();
  const bool is_default =
    has_default &&
    Value::NotDistinctFrom(OwnValue(context, option), kept->second);
  if (!is_set || (is_default && !option.set_callback)) {
    if (context.Session().InTransactionBlock()) {
      NoteChange(context, option, scope);
    }
    session.user_settings.Choose(option.index, false);
    return;
  }
  if (!is_default) {
    Settings::CheckLock(context, named.name);
  }
  if (has_default) {
    Store(context, option, scope, kept->second, /*is_reset=*/true,
          /*chosen=*/false);
    return;
  }
  NoteChange(context, option, scope);
  auto value = option.initial.value;
  RunCallback(context, option, scope, value, /*is_reset=*/true);
  Forget(context, option, scope);
  session.user_settings.Choose(option.index, false);
}

}  // namespace

uint32_t Settings::IndexOf(std::string_view name) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  SDB_ASSERT(option, name);
  return option->index;
}

const StoredSetting& Settings::Find(const RuntimeConfig& config,
                                    uint32_t index) {
  return config.user_settings.Get(index);
}

const StoredSetting& Settings::Find(const ClientContext& context,
                                    uint32_t index) {
  if (context.uses) {
    context.uses->NoteSetting(index);
  }
  const auto* own = context.config.user_settings.Find(index);
  return own ? *own : Find(irs::Runtime::Get().Config(), index);
}

SettingLookupResult Settings::Read(const ClientContext& context,
                                   const ConfigurationOption& option,
                                   Value& result) {
  if (option.to_shown) {
    const auto found = Read(context, StoredAs(option), result);
    result = option.to_shown(result);
    return found;
  }
  const auto& config = irs::Runtime::Get().Config();
  if (option.IsGeneric()) {
    const auto& stored = Find(context, option.index);
    const bool own = context.config.user_settings.IsSet(option.index);
    if (!own && stored.value.IsNull() &&
        !config.user_settings.IsSet(option.index)) {
      return {};
    }
    result = stored.value;
    return {own ? SettingScope::LOCAL : SettingScope::GLOBAL};
  }
  if (option.get_local) {
    result = option.get_local(context);
    if (!option.get_global || !result.IsNull()) {
      return {SettingScope::LOCAL};
    }
  }
  result = option.get_global(config);
  return {SettingScope::GLOBAL};
}

SettingLookupResult Settings::Read(const ClientContext& context,
                                   const sdb::catalog::RunScope* scope,
                                   const ConfigurationOption& option,
                                   Value& result) {
  static const auto kSearchPath = IndexOf(SearchPathSetting::Name);
  if (option.index == kSearchPath && scope && scope->names.path) {
    result = Value{sdb::catalog::ToString(*scope->names.path)};
    return {SettingScope::LOCAL};
  }
  const auto found = Read(context, option, result);
  if (found && context.uses) {
    context.uses->NoteSetting(option.name, result);
  }
  return found;
}

Value Settings::StartValue(const ClientContext& context,
                           const ConfigurationOption& option) {
  if (option.to_shown) {
    return option.to_shown(StartValue(context, StoredAs(option)));
  }
  if (option.scope == SettingScopeTarget::LOCAL_ONLY) {
    const auto& defaults = context.config.session_defaults;
    const auto kept = defaults.find(option.index);
    return kept == defaults.end() ? option.initial.value : kept->second;
  }
  return irs::Runtime::Get().Config().StartValue(option);
}

Value Settings::ResetValue(const ClientContext& context,
                           const ConfigurationOption& option) {
  if (option.to_shown) {
    return option.to_shown(ResetValue(context, StoredAs(option)));
  }
  const auto& defaults = context.config.session_defaults;
  if (const auto kept = defaults.find(option.index); kept != defaults.end()) {
    return kept->second;
  }
  const auto& config = irs::Runtime::Get().Config();
  if (option.scope == SettingScopeTarget::GLOBAL_ONLY) {
    return config.StartValue(option);
  }
  if (option.IsGeneric()) {
    return config.user_settings.Get(option.index).value;
  }
  return option.get_global ? option.get_global(config) : option.initial.value;
}

bool Settings::IsOfSession(const ClientContext& context,
                           const ConfigurationOption& option,
                           const Value& shown) {
  const auto& stored = StoredAs(option);
  if (!LivesInSession(stored) &&
      !context.config.user_settings.IsSet(stored.index)) {
    return false;
  }
  const auto own = LivesInSession(stored) ? shown : OwnValue(context, stored);
  return stored.IsGeneric() ||
         !Value::NotDistinctFrom(own, ResetValue(context, stored));
}

SetScope Settings::ScopeOf(const ConfigurationOption& option,
                           std::string_view name, SetScope scope) {
  const bool global = option.scope == SettingScopeTarget::GLOBAL_ONLY ||
                      option.scope == SettingScopeTarget::GLOBAL_DEFAULT;
  if (scope == SetScope::AUTOMATIC) {
    return global ? SetScope::GLOBAL : SetScope::SESSION;
  }
  const auto only = scope == SetScope::GLOBAL ? SettingScopeTarget::LOCAL_ONLY
                                              : SettingScopeTarget::GLOBAL_ONLY;
  if (option.scope == only) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("parameter \"", name, "\" cannot be set ",
              scope == SetScope::GLOBAL ? "globally" : "locally"));
  }
  return scope;
}

void Settings::CheckLock(const ClientContext& context, std::string_view name) {
  const auto& config = irs::Runtime::Get().Config();
  if (!Get<LockConfigurationSetting>(config) || context.Session().Starting()) {
    return;
  }
  const auto* option = RuntimeConfig::GetOptionByName(name);
  const auto& allowed = config.options.allowed_configs;
  if (option &&
      (option->name == SearchPathSetting::Name ||
       option->name == SchemaSetting::Name || allowed.contains(option->index) ||
       allowed.contains(StoredAs(*option).index))) {
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                  ERR_MSG("Cannot change configuration option \"", name,
                          "\" - the configuration has been locked"));
}

Value Settings::ValueOf(ClientContext& context, std::string_view name,
                        const LogicalType& type, const Value& input) {
  auto value = input.TryCastAs(context, type);
  if (value) {
    return std::move(*value);
  }
  if (type.id() == LogicalTypeId::BOOLEAN) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("parameter \"", name, "\" requires a Boolean value"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for parameter \"", name, "\": \"", input.ToString(),
            "\""),
    ERR_HINT("The parameter has the type ", type.ToString(), "."));
}

void Settings::ThrowNotOneOf(std::string_view name, std::string_view text,
                             std::span<const std::string_view> values) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for parameter \"", name, "\": \"", text, "\""),
    ERR_HINT("Available values: ",
             absl::AsciiStrToLower(absl::StrJoin(values, ", ")), "."));
}

static Value StoredValue(ClientContext& context,
                         const ConfigurationOption& option,
                         const Value& value) {
  auto input = Settings::ValueOf(context, option.name, option.type, value);
  return option.to_stored ? option.to_stored(input) : input;
}

void Settings::Check(ClientContext& context, std::string_view name,
                     const Value& value) {
  if (const auto* option = RuntimeConfig::GetOptionByName(name)) {
    auto input = StoredValue(context, *option, value);
    RunCallback(context, StoredAs(*option), SetScope::SESSION, input,
                /*is_reset=*/false, /*only_checks=*/true);
  }
}

void Settings::Change(ClientContext& context, std::string_view name,
                      SetScope scope, const Value& value,
                      const sdb::catalog::RoleAccess* check_as) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    StoreCustom(context, name, scope, value, /*chosen=*/true);
    return;
  }
  scope = ScopeOf(*option, name, scope);
  if (check_as) {
    CheckChange(*check_as, name, option->access, scope);
  }
  RefuseInBlock(context, name, scope, "set");
  if (value.IsNull() && option->refuses_null) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, " setting cannot be NULL"));
  }
  auto input = StoredValue(context, *option, value);
  const auto& stored = StoredAs(*option);
  CheckLock(context, option->name);
  if (scope == SetScope::GLOBAL) {
    irs::Runtime::Get().Config().SetOption(stored, input, &context);
  } else {
    Store(context, stored, scope, std::move(input), /*is_reset=*/false,
          /*chosen=*/true);
  }
}

void Settings::SetAgain(ClientContext& context, std::string_view name,
                        const Value& value) {
  const auto& option = *RuntimeConfig::GetOptionByName(name);
  CheckLock(context, option.name);
  Store(context, option, SetScope::SESSION, value, /*is_reset=*/true,
        /*chosen=*/true);
}

void Settings::Reset(ClientContext& context, std::string_view name,
                     SetScope scope, const sdb::catalog::RoleAccess* check_as) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    auto& session = context.config;
    const auto own = session.custom_settings.find(name);
    const auto kept = session.custom_defaults.find(name);
    const bool has_default = kept != session.custom_defaults.end();
    if (scope == SetScope::GLOBAL || !has_default ||
        own == session.custom_settings.end() ||
        !Value::NotDistinctFrom(own->second.value, kept->second)) {
      StoreCustom(context, name, scope, has_default ? kept->second : Value{},
                  /*chosen=*/false);
      return;
    }
    if (context.Session().InTransactionBlock()) {
      context.OnSettingChange(name, scope, own->second);
    }
    own->second.chosen = false;
    return;
  }
  scope = ScopeOf(*option, name, scope);
  if (check_as) {
    CheckChange(*check_as, name, option->access, scope);
  }
  RefuseInBlock(context, name, scope, "reset");
  ResetOption(context, *option, scope);
}

void Settings::ResetAll(ClientContext& context, SetScope scope, bool discard) {
  if (scope == SetScope::GLOBAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("RESET GLOBAL ALL is not supported"));
  }
  if (scope == SetScope::AUTOMATIC) {
    scope = SetScope::SESSION;
  }
  for (const auto& option : RuntimeConfig::GetOptions()) {
    const bool skipped =
      option.no_reset_all && !(discard && option.access.session_identity);
    if (!skipped && context.config.user_settings.IsChosen(option.index)) {
      ResetOption(context, option, scope);
    }
  }
  std::vector<std::string> names;
  for (const auto& [name, own] : context.config.custom_settings) {
    if (own.chosen) {
      names.push_back(name);
    }
  }
  for (const auto& name : names) {
    Reset(context, name, scope);
  }
}

void Settings::KeepAsDefault(ClientContext& context, std::string_view name) {
  auto& session = context.config;
  if (const auto* option = RuntimeConfig::GetOptionByName(name)) {
    const auto& stored = StoredAs(*option);
    session.session_defaults.insert_or_assign(stored.index,
                                              OwnValue(context, stored));
    session.user_settings.Choose(stored.index, false);
  } else if (const auto custom = session.custom_settings.find(name);
             custom != session.custom_settings.end()) {
    session.custom_defaults.insert_or_assign(name, custom->second.value);
    custom->second.chosen = false;
  }
}

void Settings::Restore(ClientContext& context, std::string_view name,
                       const OwnSetting& previous) {
  const auto& [value, chosen] = previous;
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    context.config.custom_settings.insert_or_assign(
      name, OwnSetting{value.IsNull() ? Value{""} : value, chosen});
    return;
  }
  if (value.type().id() == LogicalTypeId::SQLNULL) {
    Forget(context, *option, SetScope::SESSION);
  } else {
    Keep(context, *option, SetScope::SESSION, value);
  }
  context.config.user_settings.Choose(option->index, chosen);
}

Value Settings::FormatDisplayValue(ClientContext& context, const Value& value) {
  if (!value.IsNull() && value.type().id() == LogicalTypeId::BOOLEAN) {
    return Value{BooleanValue::Get(value) ? "on" : "off"};
  }
  return value.CastAs(context, LogicalType::VARCHAR);
}

std::optional<std::string> Settings::ShownText(ClientContext& context,
                                               std::string_view name,
                                               const Value& value) {
  if (!value.IsNull()) {
    return FormatDisplayValue(context, value).ToString();
  }
  return IsValidCustomName(name) ? std::nullopt : std::optional{std::string{}};
}

std::optional<std::string> Settings::FindText(
  ClientContext& context, const sdb::catalog::RunScope* scope,
  std::string_view name) {
  Value value;
  if (!context.TryGetCurrentSetting(scope, name, value) &&
      !RuntimeConfig::GetOptionByName(name)) {
    return std::nullopt;
  }
  return ShownText(context, name, value);
}

std::string Settings::CurrentText(ClientContext& context,
                                  const sdb::catalog::RunScope* scope,
                                  std::string_view name) {
  auto text = FindText(context, scope, name);
  if (!text) {
    ThrowUnrecognized(context, name);
  }
  return *std::move(text);
}

Identifier Settings::PathName(std::span<const Identifier> path) {
  return Identifier{absl::StrJoin(path, ".")};
}

bool Settings::IsValidCustomName(std::string_view name) {
  bool separated = false;
  bool part_start = true;
  for (const auto c : name) {
    if (c == '.') {
      if (part_start) {
        return false;
      }
      separated = true;
      part_start = true;
    } else if (absl::ascii_isalpha(c) || c == '_' ||
               static_cast<unsigned char>(c) >= 0x80) {
      part_start = false;
    } else if (part_start || (!absl::ascii_isdigit(c) && c != '$')) {
      return false;
    }
  }
  return separated && !part_start;
}

bool Settings::IsCustomName(std::string_view name) {
  if (!name.contains('.')) {
    return false;
  }
  if (!IsValidCustomName(name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_NAME),
      ERR_MSG("invalid configuration parameter name \"", name, "\""),
      ERR_DETAIL("Custom parameter names must be two or more simple "
                 "identifiers separated by dots."));
  }
  return true;
}

std::optional<SettingAccess> Settings::GetAccess(std::string_view name) {
  if (const auto* option = RuntimeConfig::GetOptionByName(name)) {
    return option->access;
  }
  if (IsValidCustomName(name)) {
    return SettingAccess{};
  }
  return std::nullopt;
}

void Settings::ThrowUnrecognized(ClientContext& context,
                                 std::string_view name) {
  std::vector<std::string> visible;
  if (!IsValidCustomName(name)) {
    for (const auto& option : RuntimeConfig::GetOptionNames()) {
      if (IsVisible(context.Role(), option)) {
        visible.emplace_back(option);
      }
    }
  }
  const auto candidates =
    StringUtil::CandidatesErrorMessage(visible, name, "Did you mean");
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("unrecognized configuration parameter \"", name, "\"",
                          candidates.empty() ? "" : "\n", candidates));
}

bool Settings::MayChange(const sdb::catalog::RoleAccess& role,
                         const SettingAccess& access, SetScope scope) {
  return access.context != SettingContext::INTERNAL &&
         (role.superuser || (scope != SetScope::GLOBAL &&
                             access.context != SettingContext::SUPERUSER));
}

void Settings::CheckChange(const sdb::catalog::RoleAccess& role,
                           std::string_view name, const SettingAccess& access,
                           SetScope scope) {
  if (MayChange(role, access, scope)) {
    return;
  }
  if (access.context == SettingContext::INTERNAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                    ERR_MSG("parameter \"", name, "\" cannot be changed"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
    ERR_MSG("permission denied to set parameter \"", name, "\""),
    ERR_DETAIL(scope == SetScope::GLOBAL
                 ? "Only roles with the SUPERUSER attribute may change the "
                   "server-wide value of a parameter."
                 : "Only roles with the SUPERUSER attribute may change this "
                   "parameter."));
}

bool Settings::CanRead(const sdb::catalog::RoleAccess& role,
                       const SettingAccess& access) {
  if (access.secret) {
    return role.superuser;
  }
  return !access.superuser_read ||
         sdb::catalog::Check(role, RoleCapability::ReadAllSettings);
}

void Settings::CheckRead(const sdb::catalog::RoleAccess& role,
                         std::string_view name) {
  const auto access = GetAccess(name);
  if (!access || CanRead(role, *access)) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
    ERR_MSG("permission denied to examine \"", name, "\""),
    ERR_DETAIL(access->secret
                 ? "Only roles with the SUPERUSER attribute may examine this "
                   "parameter."
                 : "Only roles with privileges of the "
                   "\"pg_read_all_settings\" role may examine this "
                   "parameter."));
}

bool Settings::IsVisible(const sdb::catalog::RoleAccess& role,
                         std::string_view name) {
  const auto access = GetAccess(name);
  return !access || (!access->no_show_all && CanRead(role, *access));
}

}  // namespace duckdb
