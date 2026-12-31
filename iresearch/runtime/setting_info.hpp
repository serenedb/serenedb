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

#include <cstdint>
#include <string_view>

#include "iresearch/runtime/set_scope.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace duckdb {

class ClientContext;
struct ConfigurationOption;
struct RuntimeConfig;

enum class SettingScope : uint8_t {
  GLOBAL,
  LOCAL,
  SECRET,
  INVALID,
};

enum class SettingScopeTarget : uint8_t {
  GLOBAL_ONLY,
  LOCAL_ONLY,
  GLOBAL_DEFAULT,
  LOCAL_DEFAULT,
};

struct SettingLookupResult {
  operator bool() const noexcept { return scope != SettingScope::INVALID; }
  SettingScope GetScope() const noexcept {
    SDB_ASSERT(scope != SettingScope::INVALID);
    return scope;
  }

  SettingScope scope = SettingScope::INVALID;
};

enum class SettingContext : uint8_t {
  USER,
  SUPERUSER,
  INTERNAL,
};

struct SettingAccess {
  SettingContext context = SettingContext::SUPERUSER;
  bool superuser_read = false;
  bool no_show_all = false;
  bool session_identity = false;
  bool secret = false;
};

struct StoredSetting {
  Value value{};
  uint64_t number = 0;
};

struct OwnSetting {
  Value value{};
  bool chosen = false;
};

struct SettingCallbackInfo {
  RuntimeConfig& config;
  const ConfigurationOption& option;
  ClientContext* context = nullptr;
  SetScope scope = SetScope::GLOBAL;
  bool is_reset = false;
  //! The value is only checked and nothing may change, as for ALTER ROLE ...
  //! SET
  bool only_checks = false;
};

struct ConfigurationOption {
  bool IsGeneric() const noexcept {
    return !get_global && !get_local && !to_stored;
  }

  uint32_t StoredIndex() const noexcept {
    return to_stored ? stored_as : index;
  }

  std::string_view name;
  std::string_view description;
  LogicalType type;
  SettingScopeTarget scope = SettingScopeTarget::GLOBAL_ONLY;
  SettingAccess access;
  bool is_debug = false;
  bool is_deprecated = false;
  bool no_reset_all = false;
  bool survives_rollback = false;
  bool refuses_null = false;
  StoredSetting initial;
  uint64_t (*number)(std::string_view name, const Value& value) = nullptr;
  void (*set_callback)(SettingCallbackInfo& info, Value& input) = nullptr;
  Value (*get_global)(const RuntimeConfig& config) = nullptr;
  void (*set_global)(RuntimeConfig& config, const Value& input) = nullptr;
  void (*reset_global)(RuntimeConfig& config) = nullptr;
  Value (*get_local)(const ClientContext& context) = nullptr;
  void (*set_local)(ClientContext& context, const Value& input,
                    SetScope scope) = nullptr;
  void (*reset_local)(ClientContext& context, SetScope scope) = nullptr;
  Value (*to_stored)(const Value& shown) = nullptr;
  Value (*to_shown)(const Value& stored) = nullptr;
  uint32_t stored_as = 0;
  uint32_t index = 0;
};

}  // namespace duckdb
