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

#include <absl/algorithm/container.h>

#include <atomic>
#include <iresearch/common/enums/set_scope.hpp>
#include <iresearch/common/enums/trigger_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/setting_info.hpp>
#include <iresearch/parser/parsed_data/transaction_info.hpp>
#include <iresearch/transaction/meta_transaction.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <vector>

namespace duckdb {

class ClientContext;
struct DBConfig;

}  // namespace duckdb
namespace sdb {

enum class PasswordEncryption : uint8_t {
  Md5,
  ScramSha256,
};

enum class Rendering : uint8_t {
  Postgres,
  Duckdb,
};

using IsolationLevel = duckdb::TransactionIsolationLevel;

struct CreateroleSelfGrant {
  bool inherit = false;
  bool set = false;
};

CreateroleSelfGrant GetCreateroleSelfGrant(duckdb::ClientContext& context);

duckdb::ReplicationRole GetReplicationRole(duckdb::ClientContext& context);

duckdb::Value GetGlobalSetting(const duckdb::DBConfig& config,
                               std::string_view name);

using SetVariableCallback = void (*)(duckdb::ClientContext& context,
                                     duckdb::SetScope scope,
                                     duckdb::Value& parameter);
using ResetVariableCallback = void (*)(duckdb::ClientContext& context,
                                       duckdb::SetScope scope);

struct VariableDescription {
  duckdb::SettingAccess access;
  duckdb::LogicalTypeId type;
  std::string_view description;
  duckdb::Value (*default_value)() = nullptr;
  SetVariableCallback set_callback = nullptr;
  ResetVariableCallback reset_callback = nullptr;
  duckdb::SetScope scope = duckdb::SetScope::AUTOMATIC;
  bool rebind = false;
};

const VariableDescription* FindVariable(std::string_view name);

std::string_view GetOriginalName(std::string_view name);

int64_t ParseDurationMillis(std::string_view name, std::string_view text,
                            double unitless_ms);

bool IsNonTransactionalSetting(std::string_view name);

namespace connector {

duckdb::Value ValidateSetting(duckdb::ClientContext& context,
                              std::string_view name,
                              const duckdb::Value& value);

template<typename Options>
std::vector<std::string_view> SortedOptionNames(const Options& options) {
  std::vector<std::string_view> names;
  names.reserve(options.size());
  for (const auto& option : options) {
    if constexpr (requires { option.GetIdentifierName(); }) {
      names.push_back(option.GetIdentifierName());
    } else {
      names.push_back(option.first);
    }
  }
  absl::c_sort(names);
  return names;
}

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
