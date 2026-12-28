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

#include "server/catalog/secret/default_secrets.hpp"

#include <absl/strings/ascii.h>

#include <cstdlib>
#include <memory>
#include <string_view>
#include <utility>

#include "server/catalog/secret/key_value_secret.hpp"
#include "server/catalog/secret/secret.hpp"

namespace duckdb {
namespace {

constexpr const char* kProxyOptions[] = {
  "http_proxy",
  "http_proxy_password",
  "http_proxy_username",
};

const char* FromEnvironment(const char* name) {
  const auto* value = std::getenv(name);
  return value ? value : std::getenv(absl::AsciiStrToUpper(name).c_str());
}

template<bool Environment>
std::unique_ptr<KeyValueSecret> Create(ClientContext& context,
                                       CreateSecretInput& input) {
  auto secret = std::make_unique<KeyValueSecret>(input.scope, input.type,
                                                 input.provider, input.name);
  for (const auto* option : kProxyOptions) {
    if constexpr (Environment) {
      if (const auto* value = FromEnvironment(option)) {
        secret->secret_map[option] = Value{value};
      }
    }
    secret->TrySetValue(option, input);
  }
  for (const auto* option :
       {"verify_ssl", "extra_http_headers", "bearer_token"}) {
    secret->TrySetValue(option, input);
  }
  secret->redact_keys = {"http_proxy_password", "bearer_token"};
  return secret;
}

}  // namespace

void RegisterHttpSecrets(BuiltinFunctions& loader) {
  named_parameter_type_map_t parameters{
    {"verify_ssl", LogicalType::BOOLEAN},
    {"extra_http_headers",
     LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
    {"bearer_token", LogicalType::VARCHAR},
  };
  for (const auto* option : kProxyOptions) {
    parameters.emplace(option, LogicalType::VARCHAR);
  }
  auto type = std::make_shared<sdb::catalog::SecretTypeDefinition>();
  type->providers.emplace_back("config", &Create<false>, parameters);
  type->providers.emplace_back("env", &Create<true>, std::move(parameters));
  loader.Add(sdb::catalog::Kind::SecretType, "http", std::move(type));
}

}  // namespace duckdb
