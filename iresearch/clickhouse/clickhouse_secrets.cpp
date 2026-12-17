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

#include "iresearch/clickhouse/clickhouse_secrets.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <string_view>

namespace duckdb {
namespace {

struct Option {
  std::string_view name;
  std::string_view option;
};

constexpr Option kOptions[] = {
  {"host", "host"},
  {"hostname", "host"},
  {"port", "port"},
  {"user", "user"},
  {"username", "user"},
  {"password", "password"},
  {"database", "database"},
  {"dbname", "database"},
  {"db", "database"},
  {"secure", "secure"},
  {"compression", "compression"},
  {"uri", "uri"},
};

std::unique_ptr<BaseSecret> CreateSecret(ClientContext&,
                                         CreateSecretInput& input) {
  auto result = std::make_unique<KeyValueSecret>(
    std::vector<std::string>{}, Identifier{"clickhouse"}, Identifier{"config"},
    input.name);
  for (const auto& [name, value] : input.options) {
    const auto lower = absl::AsciiStrToLower(name);
    const auto* option = absl::c_find_if(
      kOptions, [&](const Option& entry) { return entry.name == lower; });
    if (option == std::end(kOptions)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unknown named parameter for a ClickHouse secret: '", name,
                "'"));
    }
    result->secret_map[Identifier{std::string{option->option}}] =
      value.ToString();
  }
  result->redact_keys = {Identifier{"password"}, Identifier{"uri"}};
  return result;
}

}  // namespace

SecretType ClickHouseSecretType() {
  SecretType type;
  type.name = "clickhouse";
  type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
  type.default_provider = "config";
  return type;
}

CreateSecretFunction ClickHouseSecretFunction() {
  CreateSecretFunction function{
    "clickhouse", Identifier{"config"}, CreateSecret, {}};
  for (const auto& option : kOptions) {
    function.named_parameters[Identifier{std::string{option.name}}] =
      LogicalType::VARCHAR;
  }
  return function;
}

}  // namespace duckdb
