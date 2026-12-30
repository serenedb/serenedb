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

#include "server/session/settings/settings.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/session/connection_context.hpp"

namespace sdb {
namespace {

const duckdb::ConfigurationOption& StoredAs(
  const duckdb::ConfigurationOption& option) {
  return option.to_stored
           ? duckdb::RuntimeConfig::GetOptions()[option.stored_as]
           : option;
}

void RefuseInBlock(duckdb::ClientContext& context, std::string_view name,
                   duckdb::SetScope scope, std::string_view change) {
  if (scope == duckdb::SetScope::GLOBAL &&
      ConnectionContext::Get(context).Session().InTransactionBlock()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("parameter \"", name, "\" is global and cannot be ",
                            change, " inside a transaction"));
  }
}

bool LivesInSession(const duckdb::ConfigurationOption& option) {
  return option.get_local && option.survives_rollback;
}

duckdb::Value OwnValue(const duckdb::ClientContext& context,
                       const duckdb::ConfigurationOption& option) {
  if (LivesInSession(option)) {
    return option.get_local(context);
  }
  const auto* own = context.config.user_settings.Find(option.index);
  return own ? own->value : duckdb::Value{};
}

void NoteChange(duckdb::ClientContext& context,
                const duckdb::ConfigurationOption& option,
                duckdb::SetScope scope) {
  if (option.survives_rollback) {
    ConnectionContext::Get(context).Session().SettingChanged();
  } else {
    ConnectionContext::Get(context).OnSettingChange(
      option.name, scope,
      {OwnValue(context, option),
       context.config.user_settings.IsChosen(option.index)});
  }
}

void RunCallback(duckdb::ClientContext& context,
                 const duckdb::ConfigurationOption& option,
                 duckdb::SetScope scope, duckdb::Value& value, bool is_reset,
                 bool only_checks = false) {
  if (option.set_callback) {
    duckdb::SettingCallbackInfo info{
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

void Keep(duckdb::ClientContext& context,
          const duckdb::ConfigurationOption& option, duckdb::SetScope scope,
          duckdb::Value value) {
  if (option.set_local) {
    option.set_local(context, value, scope);
  }
  if (!LivesInSession(option)) {
    context.config.user_settings.Set(option.index, std::move(value));
  }
}

void Forget(duckdb::ClientContext& context,
            const duckdb::ConfigurationOption& option, duckdb::SetScope scope) {
  if (option.reset_local) {
    option.reset_local(context, scope);
  } else if (option.set_local) {
    option.set_local(context, option.initial.value, scope);
  }
  context.config.user_settings.Clear(option.index);
}

void Store(duckdb::ClientContext& context,
           const duckdb::ConfigurationOption& option, duckdb::SetScope scope,
           duckdb::Value value, bool is_reset, bool chosen) {
  NoteChange(context, option, scope);
  RunCallback(context, option, scope, value, is_reset);
  Keep(context, option, scope, std::move(value));
  context.config.user_settings.Choose(option.index, chosen);
}

void StoreCustom(duckdb::ClientContext& context, std::string_view name,
                 duckdb::SetScope scope, const duckdb::Value& value,
                 bool chosen) {
  if (!SessionSettings::IsCustomName(name)) {
    SessionSettings::ThrowUnrecognized(context, name);
  }
  if (scope == duckdb::SetScope::GLOBAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("parameter \"", name, "\" cannot be set globally"));
  }
  SessionSettings::CheckLock(context, name);
  auto& settings = context.config.custom_settings;
  const auto previous = settings.find(name);
  ConnectionContext::Get(context).OnSettingChange(
    name, scope,
    previous == settings.end() ? duckdb::OwnSetting{} : previous->second);
  settings.insert_or_assign(
    name, duckdb::OwnSetting{
            duckdb::Value{value.IsNull() ? std::string{} : value.ToString()},
            chosen});
}

void ResetOption(duckdb::ClientContext& context,
                 const duckdb::ConfigurationOption& named,
                 duckdb::SetScope scope) {
  const auto& option = StoredAs(named);
  if (scope == duckdb::SetScope::GLOBAL) {
    SessionSettings::CheckLock(context, named.name);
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
    duckdb::Value::NotDistinctFrom(OwnValue(context, option), kept->second);
  if (!is_set || (is_default && !option.set_callback)) {
    if (ConnectionContext::Get(context).Session().InTransactionBlock()) {
      NoteChange(context, option, scope);
    }
    session.user_settings.Choose(option.index, false);
    return;
  }
  if (!is_default) {
    SessionSettings::CheckLock(context, named.name);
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

duckdb::SettingLookupResult SessionSettings::Read(
  const duckdb::ClientContext& context,
  const duckdb::ConfigurationOption& option, duckdb::Value& result) {
  if (option.to_shown) {
    const auto found = Read(context, StoredAs(option), result);
    result = option.to_shown(result);
    return found;
  }
  const auto& config = irs::Runtime::Get().Config();
  if (option.IsGeneric()) {
    const auto& stored = duckdb::Settings::Find(context, option.index);
    const bool own = context.config.user_settings.IsSet(option.index);
    if (!own && stored.value.IsNull() &&
        !config.user_settings.IsSet(option.index)) {
      return {};
    }
    result = stored.value;
    return {own ? duckdb::SettingScope::LOCAL : duckdb::SettingScope::GLOBAL};
  }
  if (option.get_local) {
    result = option.get_local(context);
    if (!option.get_global || !result.IsNull()) {
      return {duckdb::SettingScope::LOCAL};
    }
  }
  result = option.get_global(config);
  return {duckdb::SettingScope::GLOBAL};
}

duckdb::SettingLookupResult SessionSettings::Read(
  const duckdb::ClientContext& context, const catalog::RunScope* scope,
  const duckdb::ConfigurationOption& option, duckdb::Value& result) {
  static const auto kSearchPath =
    duckdb::Settings::IndexOf(duckdb::SearchPathSetting::Name);
  if (option.index == kSearchPath && scope && scope->names.path) {
    result = duckdb::Value{catalog::ToString(*scope->names.path)};
    return {duckdb::SettingScope::LOCAL};
  }
  const auto found = Read(context, option, result);
  if (auto* uses = ConnectionContext::Get(context).Uses(); uses && found) {
    uses->NoteSetting(option.name, result);
  }
  return found;
}

duckdb::Value SessionSettings::StartValue(
  const duckdb::ClientContext& context,
  const duckdb::ConfigurationOption& option) {
  if (option.to_shown) {
    return option.to_shown(StartValue(context, StoredAs(option)));
  }
  if (option.scope == duckdb::SettingScopeTarget::LOCAL_ONLY) {
    const auto& defaults = context.config.session_defaults;
    const auto kept = defaults.find(option.index);
    return kept == defaults.end() ? option.initial.value : kept->second;
  }
  return irs::Runtime::Get().Config().StartValue(option);
}

duckdb::Value SessionSettings::ResetValue(
  const duckdb::ClientContext& context,
  const duckdb::ConfigurationOption& option) {
  if (option.to_shown) {
    return option.to_shown(ResetValue(context, StoredAs(option)));
  }
  const auto& defaults = context.config.session_defaults;
  if (const auto kept = defaults.find(option.index); kept != defaults.end()) {
    return kept->second;
  }
  const auto& config = irs::Runtime::Get().Config();
  if (option.scope == duckdb::SettingScopeTarget::GLOBAL_ONLY) {
    return config.StartValue(option);
  }
  if (option.IsGeneric()) {
    return config.user_settings.Get(option.index).value;
  }
  return option.get_global ? option.get_global(config) : option.initial.value;
}

bool SessionSettings::IsOfSession(const duckdb::ClientContext& context,
                                  const duckdb::ConfigurationOption& option,
                                  const duckdb::Value& shown) {
  const auto& stored = StoredAs(option);
  if (!LivesInSession(stored) &&
      !context.config.user_settings.IsSet(stored.index)) {
    return false;
  }
  const auto own = LivesInSession(stored) ? shown : OwnValue(context, stored);
  return stored.IsGeneric() ||
         !duckdb::Value::NotDistinctFrom(own, ResetValue(context, stored));
}

duckdb::SetScope SessionSettings::ScopeOf(
  const duckdb::ConfigurationOption& option, std::string_view name,
  duckdb::SetScope scope) {
  const bool global =
    option.scope == duckdb::SettingScopeTarget::GLOBAL_ONLY ||
    option.scope == duckdb::SettingScopeTarget::GLOBAL_DEFAULT;
  if (scope == duckdb::SetScope::AUTOMATIC) {
    return global ? duckdb::SetScope::GLOBAL : duckdb::SetScope::SESSION;
  }
  const auto only = scope == duckdb::SetScope::GLOBAL
                      ? duckdb::SettingScopeTarget::LOCAL_ONLY
                      : duckdb::SettingScopeTarget::GLOBAL_ONLY;
  if (option.scope == only) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("parameter \"", name, "\" cannot be set ",
              scope == duckdb::SetScope::GLOBAL ? "globally" : "locally"));
  }
  return scope;
}

void SessionSettings::CheckLock(const duckdb::ClientContext& context,
                                std::string_view name) {
  const auto& config = irs::Runtime::Get().Config();
  if (!duckdb::Settings::Get<duckdb::LockConfigurationSetting>(config) ||
      ConnectionContext::Get(context).Session().Starting()) {
    return;
  }
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
  const auto is_same = [&](uint32_t allowed) {
    const auto& options = duckdb::RuntimeConfig::GetOptions();
    return StoredAs(options[allowed]).index == StoredAs(*option).index;
  };
  if (option && (option->name == duckdb::SearchPathSetting::Name ||
                 option->name == duckdb::SchemaSetting::Name ||
                 absl::c_any_of(config.options.allowed_configs, is_same))) {
    return;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                  ERR_MSG("Cannot change configuration option \"", name,
                          "\" - the configuration has been locked"));
}

duckdb::Value SessionSettings::ValueOf(duckdb::ClientContext& context,
                                       std::string_view name,
                                       const duckdb::LogicalType& type,
                                       const duckdb::Value& input) {
  auto value = input.TryCastAs(context, type);
  if (value) {
    return std::move(*value);
  }
  if (type.id() == duckdb::LogicalTypeId::BOOLEAN) {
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

static duckdb::Value StoredValue(duckdb::ClientContext& context,
                                 const duckdb::ConfigurationOption& option,
                                 const duckdb::Value& value) {
  auto input =
    SessionSettings::ValueOf(context, option.name, option.type, value);
  return option.to_stored ? option.to_stored(input) : input;
}

void SessionSettings::Check(duckdb::ClientContext& context,
                            std::string_view name, const duckdb::Value& value) {
  if (const auto* option = duckdb::RuntimeConfig::GetOptionByName(name)) {
    auto input = StoredValue(context, *option, value);
    if (option->scope != duckdb::SettingScopeTarget::GLOBAL_ONLY) {
      RunCallback(context, StoredAs(*option), duckdb::SetScope::SESSION, input,
                  /*is_reset=*/false, /*only_checks=*/true);
    }
  }
}

void SessionSettings::Change(duckdb::ClientContext& context,
                             std::string_view name, duckdb::SetScope scope,
                             const duckdb::Value& value,
                             const catalog::RoleAccess* check_as) {
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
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
  if (scope == duckdb::SetScope::GLOBAL) {
    irs::Runtime::Get().Config().SetOption(stored, input, &context);
  } else {
    Store(context, stored, scope, std::move(input), /*is_reset=*/false,
          /*chosen=*/true);
  }
}

void SessionSettings::SetAgain(duckdb::ClientContext& context,
                               std::string_view name,
                               const duckdb::Value& value) {
  const auto& option = *duckdb::RuntimeConfig::GetOptionByName(name);
  CheckLock(context, option.name);
  Store(context, option, duckdb::SetScope::SESSION, value, /*is_reset=*/true,
        /*chosen=*/true);
}

void SessionSettings::Reset(duckdb::ClientContext& context,
                            std::string_view name, duckdb::SetScope scope,
                            const catalog::RoleAccess* check_as) {
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
  if (!option) {
    auto& session = context.config;
    const auto own = session.custom_settings.find(name);
    const auto kept = session.custom_defaults.find(name);
    const bool has_default = kept != session.custom_defaults.end();
    if (scope == duckdb::SetScope::GLOBAL || !has_default ||
        own == session.custom_settings.end() ||
        !duckdb::Value::NotDistinctFrom(own->second.value, kept->second)) {
      StoreCustom(context, name, scope,
                  has_default ? kept->second : duckdb::Value{},
                  /*chosen=*/false);
      return;
    }
    if (ConnectionContext::Get(context).Session().InTransactionBlock()) {
      ConnectionContext::Get(context).OnSettingChange(name, scope, own->second);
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

void SessionSettings::ResetAll(duckdb::ClientContext& context,
                               duckdb::SetScope scope, bool discard) {
  if (scope == duckdb::SetScope::GLOBAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("RESET GLOBAL ALL is not supported"));
  }
  if (scope == duckdb::SetScope::AUTOMATIC) {
    scope = duckdb::SetScope::SESSION;
  }
  for (const auto& option : duckdb::RuntimeConfig::GetOptions()) {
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

void SessionSettings::KeepAsDefault(duckdb::ClientContext& context,
                                    std::string_view name) {
  auto& session = context.config;
  if (const auto* option = duckdb::RuntimeConfig::GetOptionByName(name)) {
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

void SessionSettings::Restore(duckdb::ClientContext& context,
                              std::string_view name,
                              const duckdb::OwnSetting& previous) {
  const auto& [value, chosen] = previous;
  const auto* option = duckdb::RuntimeConfig::GetOptionByName(name);
  if (!option) {
    context.config.custom_settings.insert_or_assign(
      name,
      duckdb::OwnSetting{value.IsNull() ? duckdb::Value{""} : value, chosen});
    return;
  }
  if (value.type().id() == duckdb::LogicalTypeId::SQLNULL) {
    Forget(context, *option, duckdb::SetScope::SESSION);
  } else {
    Keep(context, *option, duckdb::SetScope::SESSION, value);
  }
  context.config.user_settings.Choose(option->index, chosen);
}

duckdb::Value SessionSettings::FormatDisplayValue(
  duckdb::ClientContext& context, const duckdb::Value& value) {
  if (!value.IsNull() && value.type().id() == duckdb::LogicalTypeId::BOOLEAN) {
    return duckdb::Value{duckdb::BooleanValue::Get(value) ? "on" : "off"};
  }
  return value.CastAs(context, duckdb::LogicalType::VARCHAR);
}

std::optional<std::string> SessionSettings::ShownText(
  duckdb::ClientContext& context, std::string_view name,
  const duckdb::Value& value) {
  if (!value.IsNull()) {
    return FormatDisplayValue(context, value).ToString();
  }
  return IsValidCustomName(name) ? std::nullopt : std::optional{std::string{}};
}

std::optional<std::string> SessionSettings::FindText(
  duckdb::ClientContext& context, const catalog::RunScope* scope,
  std::string_view name) {
  duckdb::Value value;
  if (!ConnectionContext::Get(context).TryGetCurrentSetting(scope, name,
                                                            value) &&
      !duckdb::RuntimeConfig::GetOptionByName(name)) {
    return std::nullopt;
  }
  return ShownText(context, name, value);
}

std::string SessionSettings::CurrentText(duckdb::ClientContext& context,
                                         const catalog::RunScope* scope,
                                         std::string_view name) {
  auto text = FindText(context, scope, name);
  if (!text) {
    ThrowUnrecognized(context, name);
  }
  return *std::move(text);
}

duckdb::Identifier SessionSettings::PathName(
  std::span<const duckdb::Identifier> path) {
  return duckdb::Identifier{absl::StrJoin(path, ".")};
}

bool SessionSettings::IsValidCustomName(std::string_view name) {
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

bool SessionSettings::IsCustomName(std::string_view name) {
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

std::optional<duckdb::SettingAccess> SessionSettings::GetAccess(
  std::string_view name) {
  if (const auto* option = duckdb::RuntimeConfig::GetOptionByName(name)) {
    return option->access;
  }
  if (IsValidCustomName(name)) {
    return duckdb::SettingAccess{};
  }
  return std::nullopt;
}

void SessionSettings::ThrowUnrecognized(duckdb::ClientContext& context,
                                        std::string_view name) {
  std::vector<std::string> visible;
  if (!IsValidCustomName(name)) {
    for (const auto& option : duckdb::RuntimeConfig::GetOptionNames()) {
      if (IsVisible(ConnectionContext::Get(context).Role(), option)) {
        visible.emplace_back(option);
      }
    }
  }
  const auto candidates =
    duckdb::StringUtil::CandidatesErrorMessage(visible, name, "Did you mean");
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("unrecognized configuration parameter \"", name, "\"",
                          candidates.empty() ? "" : "\n", candidates));
}

bool SessionSettings::MayChange(const catalog::RoleAccess& role,
                                const duckdb::SettingAccess& access,
                                duckdb::SetScope scope) {
  return access.context != duckdb::SettingContext::INTERNAL &&
         (role.superuser ||
          (scope != duckdb::SetScope::GLOBAL &&
           access.context != duckdb::SettingContext::SUPERUSER));
}

void SessionSettings::CheckChange(const catalog::RoleAccess& role,
                                  std::string_view name,
                                  const duckdb::SettingAccess& access,
                                  duckdb::SetScope scope) {
  if (MayChange(role, access, scope)) {
    return;
  }
  if (access.context == duckdb::SettingContext::INTERNAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                    ERR_MSG("parameter \"", name, "\" cannot be changed"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
    ERR_MSG("permission denied to set parameter \"", name, "\""),
    ERR_DETAIL(scope == duckdb::SetScope::GLOBAL
                 ? "Only roles with the SUPERUSER attribute may change the "
                   "server-wide value of a parameter."
                 : "Only roles with the SUPERUSER attribute may change this "
                   "parameter."));
}

bool SessionSettings::CanRead(const catalog::RoleAccess& role,
                              const duckdb::SettingAccess& access) {
  if (access.secret) {
    return role.superuser;
  }
  return !access.superuser_read ||
         catalog::Check(role, duckdb::RoleCapability::ReadAllSettings);
}

void SessionSettings::CheckRead(const catalog::RoleAccess& role,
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

bool SessionSettings::IsVisible(const catalog::RoleAccess& role,
                                std::string_view name) {
  const auto access = GetAccess(name);
  return !access || (!access->no_show_all && CanRead(role, *access));
}

}  // namespace sdb
