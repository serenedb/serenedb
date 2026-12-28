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

#include <bit>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "catalog/role_graph.hpp"
#include "catalog/scope.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/enums/arrow_format_version.hpp"
#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/enums/file_sync_mode.hpp"
#include "iresearch/common/enums/filter_reorder.hpp"
#include "iresearch/common/enums/integer_overflow_mode.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/enums/output_type.hpp"
#include "iresearch/common/enums/storage_block_prefetch.hpp"
#include "iresearch/common/enums/thread_pin_mode.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/utils/fixed_string.hpp"

namespace duckdb {

struct Settings {
  template<typename Setting, typename Source>
  static typename Setting::RETURN_TYPE Get(const Source& source) {
    using Type = typename Setting::RETURN_TYPE;
    const auto& stored = Find(source, Setting::SettingIndex);
    if constexpr (std::is_same_v<Type, std::string>) {
      return stored.value.IsNull() ? std::string{Setting::DefaultValue}
                                   : StringValue::Get(stored.value);
    } else {
      return static_cast<Type>(stored.number);
    }
  }

  template<irs::utils::detail::FixedString Name, typename T, typename Source>
  static T Get(const Source& source) {
    static const auto kIndex = IndexOf(Name);
    const auto& stored = Find(source, kIndex);
    if constexpr (std::is_same_v<T, std::string>) {
      return StringValue::Get(stored.value);
    } else if constexpr (std::is_same_v<T, double>) {
      return std::bit_cast<double>(stored.number);
    } else {
      return static_cast<T>(stored.number);
    }
  }

  static uint32_t IndexOf(std::string_view name);
  static const StoredSetting& Find(const RuntimeConfig& config, uint32_t index);
  static const StoredSetting& Find(const ClientContext& context,
                                   uint32_t index);
  static SettingLookupResult Read(const ClientContext& context,
                                  const ConfigurationOption& option,
                                  Value& result);
  static SettingLookupResult Read(const ClientContext& context,
                                  const sdb::catalog::RunScope* scope,
                                  const ConfigurationOption& option,
                                  Value& result);
  static Value StartValue(const ClientContext& context,
                          const ConfigurationOption& option);
  static Value ResetValue(const ClientContext& context,
                          const ConfigurationOption& option);
  static bool IsOfSession(const ClientContext& context,
                          const ConfigurationOption& option,
                          const Value& shown);

  static SetScope ScopeOf(const ConfigurationOption& option,
                          std::string_view name, SetScope scope);
  static void CheckLock(const ClientContext& context, std::string_view name);
  static void Check(ClientContext& context, std::string_view name,
                    const Value& value);
  static Value ValueOf(ClientContext& context, std::string_view name,
                       const LogicalType& type, const Value& input);
  [[noreturn]] static void ThrowNotOneOf(
    std::string_view name, std::string_view text,
    std::span<const std::string_view> values);
  static void Change(ClientContext& context, std::string_view name,
                     SetScope scope, const Value& value,
                     const sdb::catalog::RoleAccess* check_as = nullptr);
  static void SetAgain(ClientContext& context, std::string_view name,
                       const Value& value);
  static void Reset(ClientContext& context, std::string_view name,
                    SetScope scope,
                    const sdb::catalog::RoleAccess* check_as = nullptr);
  static void ResetAll(ClientContext& context, SetScope scope, bool discard);
  static void KeepAsDefault(ClientContext& context, std::string_view name);
  static void Restore(ClientContext& context, std::string_view name,
                      const OwnSetting& previous);

  static Value FormatDisplayValue(ClientContext& context, const Value& value);
  static std::optional<std::string> ShownText(ClientContext& context,
                                              std::string_view name,
                                              const Value& value);
  static std::optional<std::string> FindText(
    ClientContext& context, const sdb::catalog::RunScope* scope,
    std::string_view name);
  static std::string CurrentText(ClientContext& context,
                                 const sdb::catalog::RunScope* scope,
                                 std::string_view name);
  static Identifier PathName(std::span<const Identifier> path);
  static bool IsValidCustomName(std::string_view name);
  static bool IsCustomName(std::string_view name);

  static std::optional<SettingAccess> GetAccess(std::string_view name);
  [[noreturn]] static void ThrowUnrecognized(ClientContext& context,
                                             std::string_view name);
  static bool MayChange(const sdb::catalog::RoleAccess& role,
                        const SettingAccess& access, SetScope scope);
  static void CheckChange(const sdb::catalog::RoleAccess& role,
                          std::string_view name, const SettingAccess& access,
                          SetScope scope);
  static bool CanRead(const sdb::catalog::RoleAccess& role,
                      const SettingAccess& access);
  static void CheckRead(const sdb::catalog::RoleAccess& role,
                        std::string_view name);
  static bool IsVisible(const sdb::catalog::RoleAccess& role,
                        std::string_view name);
};

template<typename E>
E SettingEnum(std::string_view name, std::string_view text) {
  if (const auto result = TryEnumFromString<E>(text)) {
    return *result;
  }
  Settings::ThrowNotOneOf(name, text, magic_enum::enum_names<E>());
}

template<typename T>
uint64_t SettingNumber(std::string_view name, const Value& value) {
  if constexpr (std::is_enum_v<T>) {
    return static_cast<uint64_t>(SettingEnum<T>(name, StringValue::Get(value)));
  } else if constexpr (std::is_same_v<T, double>) {
    return std::bit_cast<uint64_t>(DoubleValue::Get(value));
  } else {
    return static_cast<uint64_t>(value.GetValueUnsafe<T>());
  }
}

#include "iresearch/main/settings.gen.inc"

}  // namespace duckdb
