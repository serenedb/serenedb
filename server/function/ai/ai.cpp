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

#include "server/function/ai/ai.hpp"

#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <string_view>
#include <utility>

#include "server/catalog/secret/key_value_secret.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/function/ai/common.hpp"
#include "server/function/builtin/loader.hpp"

namespace sdb::connector {
namespace {

constexpr std::string_view kOpenAIKeys[] = {
  "api_key", "base_url", "model", "chat_path", "embeddings_path",
};
constexpr std::string_view kTypeSafeKeys[] = {
  "api_key",
  "base_url",
  "model",
  "path",
};

std::unique_ptr<duckdb::KeyValueSecret> CreateSecret(
  duckdb::ClientContext&, duckdb::CreateSecretInput& input) {
  auto scope = input.scope;
  if (scope.empty()) {
    scope.emplace_back(absl::StrCat(input.type.GetIdentifierName(), "://"));
  }
  auto secret = std::make_unique<duckdb::KeyValueSecret>(
    std::move(scope), input.type, input.provider, input.name);
  for (const auto& [key, value] : input.options) {
    secret->secret_map[duckdb::Identifier{key}] = value;
  }
  secret->redact_keys = {"api_key"};
  return secret;
}

void RegisterSecretType(duckdb::BuiltinFunctions& loader, std::string_view name,
                        std::span<const std::string_view> keys) {
  duckdb::named_parameter_type_map_t parameters;
  for (const auto key : keys) {
    parameters.emplace(key, duckdb::LogicalType::VARCHAR);
  }
  auto type = std::make_shared<catalog::SecretTypeDefinition>();
  type->providers.emplace_back("config", &CreateSecret, std::move(parameters));
  loader.Add(catalog::Kind::SecretType, name, std::move(type));
}

}  // namespace

void RegisterAIFunctions(duckdb::BuiltinFunctions& loader) {
  RegisterSecretType(loader, ai::kOpenAISecretType, kOpenAIKeys);
  RegisterSecretType(loader, ai::kTypeSafeSecretType, kTypeSafeKeys);

  ai::RegisterEmbeddingFunctions(loader);
  ai::RegisterTextFunctions(loader);
  ai::RegisterSystemOneFunction(loader);
  ai::RegisterAggregateFunctions(loader);
}

}  // namespace sdb::connector
