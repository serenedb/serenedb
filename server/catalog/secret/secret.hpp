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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/catalog/secret/secrets_of.hpp"
#include "server/function/named_parameter_map.hpp"

namespace sdb::catalog {

struct SecretProvider {
  std::string name;
  std::unique_ptr<duckdb::KeyValueSecret> (*create)(
    duckdb::ClientContext& context, duckdb::CreateSecretInput& input) = nullptr;
  duckdb::named_parameter_type_map_t parameters;
};

void AddTextOptions(duckdb::named_parameter_type_map_t& parameters,
                    std::span<const std::string_view> names);

struct SecretTypeDefinition : Definition {
  static constexpr auto kKind = Kind::SecretType;

  std::string module;
  std::vector<SecretProvider> providers;
};

class SecretValues final : public Running {
 public:
  using Ptr = std::shared_ptr<const duckdb::KeyValueSecret>;

  explicit SecretValues(Ptr values = nullptr) : _values{std::move(values)} {}

  Ptr Known() const ABSL_LOCKS_EXCLUDED(_mutex);
  Ptr Get(duckdb::ClientContext* context, const Object& secret)
    ABSL_LOCKS_EXCLUDED(_mutex);
  Ptr Renew(duckdb::ClientContext* context, const Object& secret,
            const duckdb::KeyValueSecret& seen) ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  Ptr Fetched(const duckdb::KeyValueSecret* seen,
              absl::FunctionRef<Ptr()> fetch) ABSL_LOCKS_EXCLUDED(_mutex);

  mutable absl::Mutex _mutex;
  Ptr _values ABSL_GUARDED_BY(_mutex);
  bool _fetching ABSL_GUARDED_BY(_mutex) = false;
};

SecretValues::Ptr RenewInTime(
  SecretValues::Ptr known,
  absl::FunctionRef<SecretValues::Ptr(const duckdb::KeyValueSecret& seen)>
    renew);

std::optional<size_t> MatchedLength(std::span<const std::string> scope,
                                    std::string_view path);
ObjectPtr FindSecret(duckdb::ClientContext* context, SecretsOf whose,
                     std::string_view type, std::string_view path);
ObjectPtr FindSecretByName(duckdb::ClientContext& context, SecretsOf whose,
                           std::string_view name);
ObjectPtr GetSecretByName(duckdb::ClientContext& context, SecretsOf whose,
                          std::string_view name);
bool MayUseSecretFor(duckdb::ClientContext& context, const RoleAccess& role,
                     std::string_view path);
std::string WhySecretIsUnused(duckdb::ClientContext* context,
                              std::span<const char* const> types,
                              std::string_view path);

SecretValues::Ptr ValuesOf(duckdb::ClientContext* context,
                           const Object& secret);
SecretValues::Ptr ListedValuesOf(const Object& secret);
void LogRenewed(const duckdb::ClientContext* context,
                const duckdb::KeyValueSecret& renewed);

SecretDefinition BindSecret(std::string_view type, std::string_view provider,
                            std::vector<std::string> scope,
                            const Options& options);
ObjectPtr MakeSecret(duckdb::ClientContext& context, Header header,
                     SecretDefinition definition);

}  // namespace sdb::catalog
