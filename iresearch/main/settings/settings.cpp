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

#include "catalog/plan_uses.h"
#include "catalog/rights.h"
#include "catalog/session.h"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

const ConfigurationOption& StoredAs(const ConfigurationOption& option) {
  return option.to_stored ? RuntimeConfig::GetOptions()[option.stored_as] : option;
}

void CheckLock(const ConfigurationOption* option, std::string_view name) {
  const auto& config = irs::Runtime::Get().Config();
  if (!Settings::Get<LockConfigurationSetting>(config) ||
      (option && (option->name == SearchPathSetting::Name ||
                  option->name == SchemaSetting::Name ||
                  config.options.allowed_configs.contains(option->index)))) {
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                  ERR_MSG("Cannot change configuration option \"", name,
                          "\" - the configuration has been locked"));
}

void RefuseInBlock(ClientContext& context, std::string_view name,
                   SetScope scope, std::string_view change) {
  if (scope == SetScope::GLOBAL && context.Session().InTransactionBlock()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("parameter \"", name, "\" is global and cannot be ", change,
              " inside a transaction"));
  }
}

Value OwnValue(const ClientContext& context,
               const ConfigurationOption& option) {
  if (option.get_local) {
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
    context.OnSettingChange(option.name, scope, OwnValue(context, option));
  }
}

void Store(ClientContext& context, const ConfigurationOption& option,
           SetScope scope, Value value) {
  CheckLock(&option, option.name);
  auto& config = irs::Runtime::Get().Config();
  if (scope == SetScope::GLOBAL) {
    config.SetOption(option, value, &context);
    return;
  }
  NoteChange(context, option, scope);
  if (option.set_local) {
    option.set_local(context, value, scope);
    return;
  }
  if (option.set_callback) {
    SettingCallbackInfo info{
      .config = config,
      .option = option,
      .context = &context,
      .scope = scope,
    };
    option.set_callback(info, value);
  }
  context.config.user_settings.Set(option.index, std::move(value));
}

void StoreCustom(ClientContext& context, std::string_view name, SetScope scope,
                 const Value& value) {
  if (!Settings::IsCustomName(name)) {
    Settings::ThrowUnrecognized(context, name);
  }
  if (scope == SetScope::GLOBAL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("parameter \"", name, "\" cannot be set globally"));
  }
  CheckLock(nullptr, name);
  auto& settings = context.config.custom_settings;
  const auto previous = settings.find(name);
  context.OnSettingChange(
    name, scope, previous == settings.end() ? Value{} : previous->second);
  settings.insert_or_assign(
    name, Value{value.IsNull() ? std::string{} : value.ToString()});
}

void ResetOption(ClientContext& context, const ConfigurationOption& option,
                 SetScope scope) {
  auto& config = irs::Runtime::Get().Config();
  if (scope == SetScope::GLOBAL) {
    CheckLock(&option, option.name);
    config.ResetOption(option, &context);
    return;
  }
  auto& session = context.config;
  const auto kept = session.session_defaults.find(option.index);
  const bool has_default = kept != session.session_defaults.end();
  if (!option.IsGeneric() && (has_default || !option.reset_local)) {
    const auto& value = has_default ? kept->second : option.initial.value;
    if (!Value::NotDistinctFrom(OwnValue(context, option), value)) {
      Store(context, option, scope, value);
    }
    return;
  }
  if (option.IsGeneric() && !session.user_settings.IsSet(option.index)) {
    return;
  }
  CheckLock(&option, option.name);
  NoteChange(context, option, scope);
  if (option.reset_local) {
    option.reset_local(context, scope);
    return;
  }
  auto value = has_default ? kept->second : option.initial.value;
  if (option.set_callback) {
    SettingCallbackInfo info{
      .config = config,
      .option = option,
      .context = &context,
      .scope = scope,
      .is_reset = true,
    };
    option.set_callback(info, value);
  }
  if (has_default) {
    session.user_settings.Set(option.index, std::move(value));
  } else {
    session.user_settings.Clear(option.index);
  }
}

}  // namespace

uint32_t Settings::IndexOf(std::string_view name) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  SDB_ASSERT(option, name);
  return option->index;
}

const StoredSetting& Settings::Find(const RuntimeConfig& config, uint32_t index) {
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

void Settings::Change(ClientContext& context, std::string_view name,
                      SetScope scope, const Value& value,
                      const sdb::catalog::RoleAccess* check_as) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    StoreCustom(context, name, scope, value);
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
  auto input = value.CastAs(context, option->type);
  if (option->to_stored) {
    input = option->to_stored(input);
  }
  Store(context, StoredAs(*option), scope, std::move(input));
}

void Settings::Reset(ClientContext& context, std::string_view name,
                     SetScope scope, const sdb::catalog::RoleAccess* check_as) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    const auto& defaults = context.config.custom_defaults;
    const auto kept = defaults.find(name);
    StoreCustom(context, name, scope,
                kept == defaults.end() ? Value{} : kept->second);
    return;
  }
  scope = ScopeOf(*option, name, scope);
  if (check_as) {
    CheckChange(*check_as, name, option->access, scope);
  }
  RefuseInBlock(context, name, scope, "reset");
  ResetOption(context, StoredAs(*option), scope);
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
    if (!skipped && !option.to_stored &&
        option.scope != SettingScopeTarget::GLOBAL_ONLY) {
      ResetOption(context, option, scope);
    }
  }
  std::vector<std::string> names;
  names.reserve(context.config.custom_settings.size());
  for (const auto& [name, value] : context.config.custom_settings) {
    names.push_back(name);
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
  } else if (const auto custom = session.custom_settings.find(name);
             custom != session.custom_settings.end()) {
    session.custom_defaults.insert_or_assign(name, custom->second);
  }
}

void Settings::Restore(ClientContext& context, std::string_view name,
                       const Value& previous) {
  auto& session = context.config;
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    session.custom_settings.insert_or_assign(
      name, previous.IsNull() ? Value{""} : previous);
  } else if (!option->IsGeneric()) {
    if (previous.IsNull() && option->reset_local) {
      option->reset_local(context, SetScope::SESSION);
    } else {
      option->set_local(context, previous, SetScope::SESSION);
    }
  } else if (previous.IsNull()) {
    session.user_settings.Clear(option->index);
  } else {
    session.user_settings.Set(option->index, previous);
  }
}

Value Settings::FormatDisplayValue(ClientContext& context, const Value& value) {
  if (!value.IsNull() && value.type().id() == LogicalTypeId::BOOLEAN) {
    return Value{BooleanValue::Get(value) ? "on" : "off"};
  }
  return value.CastAs(context, LogicalType::VARCHAR);
}

std::string Settings::CurrentText(ClientContext& context,
                                  std::string_view name) {
  Value value;
  if (!context.TryGetCurrentSetting(name, value)) {
    ThrowUnrecognized(context, name);
  }
  return FormatDisplayValue(context, value).ToString();
}

Identifier Settings::PathName(const std::vector<Identifier>& path) {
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
