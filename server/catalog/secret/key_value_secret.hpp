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

#include <absl/time/time.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/network/http/client.hpp"
#include "server/remote/cloud/token.hpp"

namespace duckdb {

struct CreateSecretInput {
  Identifier type;
  Identifier provider;
  Identifier name;
  std::vector<std::string> scope;
  sdb::catalog::Options options;
  bool creating = false;
};

template<typename Options>
const Value* GivenOption(const Options& options, std::string_view name) {
  const auto* value = irs::FindIn(options, name);
  return value && !value->IsNull() ? value : nullptr;
}

template<typename Options>
std::string OptionText(const Options& options, std::string_view name) {
  const auto* value = GivenOption(options, name);
  return value ? value->ToString() : std::string{};
}

enum class SecretDisplayType : uint8_t {
  REDACTED,
  UNREDACTED,
};

class KeyValueSecret final {
 public:
  KeyValueSecret(std::vector<std::string> scope, Identifier type,
                 Identifier provider, Identifier name)
    : _scope{std::move(scope)},
      _type{std::move(type)},
      _provider{std::move(provider)},
      _name{std::move(name)} {}
  explicit KeyValueSecret(const CreateSecretInput& input,
                          std::span<const std::string_view> default_scope = {})
    : KeyValueSecret{input.scope.empty()
                       ? std::vector<std::string>{default_scope.begin(),
                                                  default_scope.end()}
                       : input.scope,
                     input.type, input.provider, input.name} {}

  const std::vector<std::string>& GetScope() const noexcept { return _scope; }
  const Identifier& GetType() const noexcept { return _type; }
  const Identifier& GetProvider() const noexcept { return _provider; }
  const Identifier& GetName() const noexcept { return _name; }

  std::string ToString(
    SecretDisplayType display = SecretDisplayType::REDACTED) const;

  std::string Text(std::string_view key) const {
    return OptionText(secret_map, key);
  }
  Value TryGetValue(std::string_view key) const;
  bool TryGetValue(std::string_view key, Value& result) const;
  bool TrySetValue(const Identifier& key, const CreateSecretInput& input);
  void Complete(const Identifier& key, Value value);
  absl::Time Expiration() const;
  bool ClaimRenewal() const;
  void WaitWithRenewal() const;
  //! What gives tokens for the values of this secret. All statements share it
  //! as long as the secret has these values, except those that use another
  //! proxy than the first one.
  template<typename Make>
  std::shared_ptr<irs::cloud::TokenSource> Tokens(const irs::http::Proxy& proxy,
                                                  Make&& make) const {
    const auto& shared =
      _tokens.Get([&] { return ProxiedTokens{proxy, make()}; });
    return shared.proxy == proxy ? shared.source : make();
  }

  identifier_tree_t<Value> secret_map;
  identifier_set_t redact_keys;
  bool pending = false;

 private:
  struct ProxiedTokens {
    irs::http::Proxy proxy;
    std::shared_ptr<irs::cloud::TokenSource> source;
  };

  std::vector<std::string> _scope;
  Identifier _type;
  Identifier _provider;
  Identifier _name;
  mutable std::atomic<int64_t> _renew_after{0};
  irs::Lazy<ProxiedTokens> _tokens;
};

class KeyValueSecretReader {
 public:
  KeyValueSecretReader(FileOpener& opener, std::string_view path,
                       std::span<const char* const> types);
  KeyValueSecretReader(FileOpener& opener, std::string_view path,
                       const char* type)
    : KeyValueSecretReader{opener, path, std::span{&type, 1}} {}

  const KeyValueSecret* Secret() const noexcept { return secret.get(); }

  SettingLookupResult TryGetSecretKeyOrSetting(std::string_view secret_key,
                                               const Identifier& setting_name,
                                               Value& result) const;

  template<typename T>
  bool TryGetSecretKey(std::string_view secret_key, T& value_out) const {
    const auto* value =
      secret ? GivenOption(secret->secret_map, secret_key) : nullptr;
    if (value) {
      value_out = value->GetValue<T>();
    }
    return value;
  }

  bool Renew();

 protected:
  FileOpener& opener;
  sdb::catalog::ObjectPtr object;
  sdb::catalog::Oid server = 0;
  std::shared_ptr<const KeyValueSecret> secret;
};

}  // namespace duckdb
