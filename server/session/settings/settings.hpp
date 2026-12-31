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

#pragma once

#include <absl/cleanup/cleanup.h>

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/column_info.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/runtime/set_scope.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/scope.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/execution/explain/output_type.hpp"
#include "server/formats/arrow/version.hpp"
#include "server/function/integer_overflow_mode.hpp"
#include "server/function/types/bytea.hpp"
#include "server/function/types/xml_option.hpp"
#include "server/parser/info/transaction.hpp"
#include "server/session/settings/config.hpp"

namespace duckdb {

#include "server/session/settings/settings.gen.inc"

}  // namespace duckdb
namespace sdb {

struct SessionSettings {
  static duckdb::SettingLookupResult Read(
    const duckdb::ClientContext& context,
    const duckdb::ConfigurationOption& option, duckdb::Value& result);
  static duckdb::SettingLookupResult Read(
    const duckdb::ClientContext& context, const catalog::RunScope* scope,
    const duckdb::ConfigurationOption& option, duckdb::Value& result);
  static duckdb::Value StartValue(const duckdb::ClientContext& context,
                                  const duckdb::ConfigurationOption& option);
  static duckdb::Value ResetValue(const duckdb::ClientContext& context,
                                  const duckdb::ConfigurationOption& option);
  static bool IsOfSession(const duckdb::ClientContext& context,
                          const duckdb::ConfigurationOption& option,
                          const duckdb::Value& shown);

  static duckdb::SetScope ScopeOf(const duckdb::ConfigurationOption& option,
                                  std::string_view name,
                                  duckdb::SetScope scope);
  static void CheckLock(const duckdb::ClientContext& context,
                        std::string_view name);
  static void Check(duckdb::ClientContext& context, std::string_view name,
                    const duckdb::Value& value);
  static duckdb::Value ValueOf(duckdb::ClientContext& context,
                               std::string_view name,
                               const duckdb::LogicalType& type,
                               const duckdb::Value& input);
  static void Change(duckdb::ClientContext& context, std::string_view name,
                     duckdb::SetScope scope, const duckdb::Value& value,
                     const catalog::RoleAccess* check_as = nullptr);
  static void SetAgain(duckdb::ClientContext& context, std::string_view name,
                       const duckdb::Value& value);
  static void Reset(duckdb::ClientContext& context, std::string_view name,
                    duckdb::SetScope scope,
                    const catalog::RoleAccess* check_as = nullptr);
  static void ResetAll(duckdb::ClientContext& context, duckdb::SetScope scope,
                       bool discard);
  static void KeepAsDefault(duckdb::ClientContext& context,
                            std::string_view name);
  static void Restore(duckdb::ClientContext& context, std::string_view name,
                      const duckdb::OwnSetting& previous);

  static duckdb::Value FormatDisplayValue(duckdb::ClientContext& context,
                                          const duckdb::Value& value);
  static std::optional<std::string> ShownText(duckdb::ClientContext& context,
                                              std::string_view name,
                                              const duckdb::Value& value);
  static std::optional<std::string> FindText(duckdb::ClientContext& context,
                                             const catalog::RunScope* scope,
                                             std::string_view name);
  static std::string CurrentText(duckdb::ClientContext& context,
                                 const catalog::RunScope* scope,
                                 std::string_view name);
  static duckdb::Identifier PathName(std::span<const duckdb::Identifier> path);
  static bool IsValidCustomName(std::string_view name);
  static bool IsCustomName(std::string_view name);

  static std::optional<duckdb::SettingAccess> GetAccess(std::string_view name);
  [[noreturn]] static void ThrowUnrecognized(duckdb::ClientContext& context,
                                             std::string_view name);
  static bool MayChange(const catalog::RoleAccess& role,
                        const duckdb::SettingAccess& access,
                        duckdb::SetScope scope);
  static void CheckChange(const catalog::RoleAccess& role,
                          std::string_view name,
                          const duckdb::SettingAccess& access,
                          duckdb::SetScope scope);
  static bool CanRead(const catalog::RoleAccess& role,
                      const duckdb::SettingAccess& access);
  static void CheckRead(const catalog::RoleAccess& role, std::string_view name);
  static bool IsVisible(const catalog::RoleAccess& role, std::string_view name);
};

inline auto KeepSettings(duckdb::ClientContext& context,
                         std::span<const std::string_view> names) {
  std::vector<duckdb::OwnSetting> own;
  own.reserve(names.size());
  const auto& settings = context.config.user_settings;
  for (const auto name : names) {
    const auto index = duckdb::Settings::IndexOf(name);
    const auto* set = settings.Find(index);
    own.emplace_back(set ? set->value : duckdb::Value{},
                     settings.IsChosen(index));
  }
  return absl::Cleanup{[&context, names, own = std::move(own)] {
    for (size_t i = 0; i != names.size(); ++i) {
      SessionSettings::Restore(context, names[i], own[i]);
    }
  }};
}

}  // namespace sdb
