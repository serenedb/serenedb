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

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/rights.h"
#include "catalog/role_graph.h"
#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

bool Settings::TryGetSettingInternal(const ClientContext& context,
                                     idx_t setting_index, Value& result) {
  return context.TryGetCurrentUserSetting(setting_index, result);
}

bool Settings::TryGetSettingInternal(const DBConfig& config,
                                     idx_t setting_index, Value& result) {
  return config.TryGetCurrentUserSetting(setting_index, result);
}

void Settings::SetSettingInternal(DBConfig& config, idx_t setting_index,
                                  SetScope scope, Value target_value) {
  D_ASSERT(scope == SetScope::GLOBAL);
  config.SetOption(setting_index, std::move(target_value));
}

void Settings::SetSettingInternal(ClientContext& context, idx_t setting_index,
                                  SetScope scope, Value target_value) {
  if (scope == SetScope::GLOBAL) {
    irs::Runtime::Get().Config().SetOption(setting_index,
                                           std::move(target_value));
    return;
  }
  context.config.user_settings.SetUserSetting(setting_index,
                                              std::move(target_value));
}

Value Settings::FormatDisplayValue(ClientContext& context, const Value& value) {
  if (!value.IsNull() && value.type().id() == LogicalTypeId::BOOLEAN) {
    return Value{BooleanValue::Get(value) ? "on" : "off"};
  }
  return value.CastAs(context, LogicalType::VARCHAR);
}

std::string Settings::CurrentText(ClientContext& context,
                                  const Identifier& name) {
  Value value;
  if (!context.TryGetCurrentSetting(name, value)) {
    ThrowUnrecognized(context, name);
  }
  return FormatDisplayValue(context, value).ToString();
}

Identifier Settings::PathName(const std::vector<Identifier>& path) {
  return Identifier{absl::StrJoin(path, ".", IdentifierNameFormatter{})};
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

bool Settings::IsCustomName(const Identifier& name) {
  const std::string_view text = name;
  if (!text.contains('.')) {
    return false;
  }
  if (!IsValidCustomName(text)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_NAME),
      ERR_MSG("invalid configuration parameter name \"", text, "\""),
      ERR_DETAIL("Custom parameter names must be two or more simple "
                 "identifiers separated by dots."));
  }
  return true;
}

std::optional<SettingAccess> Settings::GetAccess(ClientContext& context,
                                                 const Identifier& name) {
  std::optional<SettingAccess> access;
  if (const auto option = DBConfig::GetOptionByName(name)) {
    access = option->access;
  } else if (IsValidCustomName(name)) {
    access.emplace();
  }
  if (access &&
      irs::Runtime::Get().Config().credential_settings.contains(name)) {
    access->secret = true;
  }
  return access;
}

void Settings::ThrowUnrecognized(ClientContext& context,
                                 const Identifier& name) {
  std::vector<Identifier> visible;
  if (!IsValidCustomName(name)) {
    for (auto& option : DBConfig::GetOptionNames()) {
      if (IsVisible(context, context.Role(), option)) {
        visible.push_back(std::move(option));
      }
    }
  }
  throw CatalogException::MissingEntry("configuration parameter", name,
                                       visible);
}

void Settings::CheckValue(ClientContext& context, const Identifier& name,
                          const Value& value) {
  if (const auto option = DBConfig::GetOptionByName(name)) {
    value.CastAs(context, DBConfig::ParseLogicalType(option->parameter_type));
  } else if (!IsCustomName(name)) {
    ThrowUnrecognized(context, name);
  }
}

bool Settings::MayChange(const sdb::catalog::RoleAccess& role,
                         const SettingAccess& access, SetScope scope) {
  return access.context != SettingContext::INTERNAL &&
         (role.superuser || (scope != SetScope::GLOBAL &&
                             access.context != SettingContext::SUPERUSER));
}

void Settings::CheckChange(const sdb::catalog::RoleAccess& role,
                           const Identifier& name, const SettingAccess& access,
                           SetScope scope) {
  if (MayChange(role, access, scope)) {
    return;
  }
  if (access.context == SettingContext::INTERNAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
                    ERR_MSG("parameter \"", name.GetIdentifierName(),
                            "\" cannot be changed"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
    ERR_MSG("permission denied to set parameter \"", name.GetIdentifierName(),
            "\""),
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

void Settings::CheckRead(ClientContext& context, const Identifier& name,
                         const sdb::catalog::RoleAccess& role) {
  const auto access = GetAccess(context, name);
  if (!access || CanRead(role, *access)) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
    ERR_MSG("permission denied to examine \"", name.GetIdentifierName(), "\""),
    ERR_DETAIL(access->secret
                 ? "Only roles with the SUPERUSER attribute may examine this "
                   "parameter."
                 : "Only roles with privileges of the "
                   "\"pg_read_all_settings\" role may examine this "
                   "parameter."));
}

bool Settings::IsVisible(ClientContext& context,
                         const sdb::catalog::RoleAccess& role,
                         const Identifier& name) {
  const auto access = GetAccess(context, name);
  return !access || (!access->no_show_all && CanRead(role, *access));
}

}  // namespace duckdb
