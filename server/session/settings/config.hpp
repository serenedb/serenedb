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

#pragma once

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/set_scope.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/trigger_type.hpp"

namespace duckdb {

class ClientContext;
struct RuntimeConfig;

}  // namespace duckdb
namespace sdb {

enum class PasswordEncryption : uint8_t {
  Md5,
  ScramSha256,
};

enum class MessageLevel : uint8_t {
  Debug5,
  Debug4,
  Debug3,
  Debug2,
  Debug1,
  Log,
  Info,
  Notice,
  Warning,
  Error,
};

enum class Rendering : uint8_t {
  Postgres,
  Duckdb,
};

struct CreateroleSelfGrant {
  bool inherit = false;
  bool set = false;
};

CreateroleSelfGrant GetCreateroleSelfGrant(duckdb::ClientContext& context);

duckdb::ReplicationRole GetReplicationRole(duckdb::ClientContext& context);

duckdb::Value GetGlobalSetting(const duckdb::RuntimeConfig& config,
                               std::string_view name);

struct SettingUnit {
  std::string_view name;
  double scale;
};

inline constexpr SettingUnit kTimeUnits[] = {
  {"us", 0.001},  {"ms", 1},      {"s", 1000},
  {"min", 60000}, {"h", 3600000}, {"d", 86400000},
};

double ParseQuantity(std::string_view name, std::string_view text,
                     double unitless, std::span<const SettingUnit> units);
std::string FormatQuantity(double value, std::span<const SettingUnit> units);

int64_t ParseDurationMillis(std::string_view name, std::string_view text,
                            double unitless_ms);
std::string FormatDuration(int64_t ms);

void RequireOneOf(std::string_view name,
                  std::span<const std::string_view> values,
                  duckdb::Value& value);

std::vector<duckdb::ConfigurationOption> TuningSettings();
std::vector<duckdb::ConfigurationOption> ServerSettings();

namespace connector {

duckdb::Value ValidateSetting(duckdb::ClientContext& context,
                              std::string_view name,
                              const duckdb::Value& value);

}  // namespace connector
}  // namespace sdb
namespace magic_enum {

template<>
[[maybe_unused]] constexpr customize::customize_t
customize::enum_name<sdb::PasswordEncryption>(
  sdb::PasswordEncryption value) noexcept {
  switch (value) {
    case sdb::PasswordEncryption::Md5:
      return "md5";
    case sdb::PasswordEncryption::ScramSha256:
      return "scram-sha-256";
  }
  return default_tag;
}

}  // namespace magic_enum
