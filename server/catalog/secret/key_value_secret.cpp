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

#include "server/catalog/secret/key_value_secret.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/remote/cloud/refresh.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

int64_t HalfwayTo(absl::Time end, absl::Time now) {
  return absl::ToUnixMillis(now + (end - now) / 2);
}

}  // namespace

std::string KeyValueSecret::ToString(SecretDisplayType display) const {
  return absl::StrCat(
    "name=", _name.GetIdentifierName(), ";type=", _type.GetIdentifierName(),
    ";provider=", _provider.GetIdentifierName(), ";serializable=true",
    _scope.empty() ? ";scope" : ";scope=", absl::StrJoin(_scope, ","), ";",
    absl::StrJoin(secret_map, ";", [&](std::string* out, const auto& entry) {
      const auto& [key, value] = entry;
      const auto redacted =
        display == SecretDisplayType::REDACTED && redact_keys.contains(key);
      absl::StrAppend(out, key.GetIdentifierName(), "=",
                      redacted ? "redacted" : value.ToString());
    }));
}

Value KeyValueSecret::TryGetValue(const Identifier& key) const {
  Value result;
  TryGetValue(key, result);
  return result;
}

bool KeyValueSecret::TryGetValue(const Identifier& key, Value& result) const {
  const auto entry = secret_map.find(key);
  if (entry == secret_map.end()) {
    return false;
  }
  result = entry->second;
  return true;
}

bool KeyValueSecret::TrySetValue(const Identifier& key,
                                 const CreateSecretInput& input) {
  const auto entry = input.options.find(key.GetIdentifierName());
  if (entry == input.options.end()) {
    return false;
  }
  secret_map[key] = entry->second;
  return true;
}

absl::Time KeyValueSecret::Expiration() const {
  Value end;
  return TryGetValue("expiration_epoch_ms", end) && !end.IsNull()
           ? absl::FromUnixMillis(end.GetValue<int64_t>())
           : absl::InfiniteFuture();
}

bool KeyValueSecret::ClaimRenewal() const {
  const auto end = Expiration();
  const auto now = absl::Now();
  if (end - now > absl::Seconds(irs::cloud::kRefreshBefore)) {
    return false;
  }
  auto after = _renew_after.load(std::memory_order_relaxed);
  return end <= now ||
         (absl::ToUnixMillis(now) >= after &&
          _renew_after.compare_exchange_strong(after, HalfwayTo(end, now),
                                               std::memory_order_relaxed));
}

void KeyValueSecret::WaitWithRenewal() const {
  _renew_after.store(HalfwayTo(Expiration(), absl::Now()),
                     std::memory_order_relaxed);
}

KeyValueSecretReader::KeyValueSecretReader(FileOpener& opener_p,
                                           std::string_view path,
                                           std::span<const char* const> types)
  : opener{opener_p} {
  auto* context = opener.TryGetClientContext().get_mutable();
  const auto whose = context
                       ? sdb::ConnectionContext::Get(*context).SecretsFor(path)
                       : sdb::catalog::SecretsOf::InstanceOnly;
  for (const auto* type : types) {
    if (context) {
      auto found = sdb::catalog::FindRemoteKeys(*context, type, path);
      if (found.keys) {
        server = found.server;
        secret = std::move(found.keys);
        return;
      }
    }
    object = sdb::catalog::FindSecret(context, whose, type, path);
    if (object) {
      secret = sdb::catalog::ValuesOf(context, *object);
      return;
    }
  }
}

SettingLookupResult KeyValueSecretReader::TryGetSecretKey(
  const Identifier& secret_key, Value& result) const {
  return secret && secret->TryGetValue(secret_key, result)
           ? SettingLookupResult{SettingScope::SECRET}
           : SettingLookupResult{};
}

SettingLookupResult KeyValueSecretReader::TryGetSecretKeyOrSetting(
  const Identifier& secret_key, const Identifier& setting_name,
  Value& result) const {
  if (auto found = TryGetSecretKey(secret_key, result)) {
    return found;
  }
  return opener.TryGetCurrentSetting(setting_name, result);
}

bool KeyValueSecretReader::Renew() {
  if (!secret) {
    return false;
  }
  auto* context = opener.TryGetClientContext().get_mutable();
  auto renewed = object
                   ? object->RunningAs<sdb::catalog::SecretValues>().Renew(
                       context, *object, *secret)
                   : sdb::catalog::RenewRemoteKeys(*context, server, *secret);
  if (!renewed || renewed == secret) {
    return false;
  }
  secret = std::move(renewed);
  return true;
}

}  // namespace duckdb
