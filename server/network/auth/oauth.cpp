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

#include "server/network/auth/oauth.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_split.h>
#include <absl/synchronization/mutex.h>
#include <ada.h>
#include <fast_float/fast_float.h>
#include <openssl/core_names.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/param_build.h>
#include <openssl/rsa.h>
#include <simdjson.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <system_error>
#include <tuple>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/builder.hpp"
#include "iresearch/utils/json/simdjson_sink.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/app/async_runtime.hpp"
#include "server/network/auth/config_file.hpp"
#include "server/network/auth/credentials.hpp"
#include "server/network/http/client.hpp"
#include "server/network/http/client_settings.hpp"
#include "server/network/io/asio_ns.hpp"

namespace sdb::network::pg {
namespace {

constexpr char kKvSep = '\x01';
constexpr std::string_view kBearerScheme = "Bearer ";
constexpr std::chrono::seconds kKeyRefreshInterval = std::chrono::minutes{1};
constexpr std::chrono::seconds kKeySetLifetime = std::chrono::minutes{10};

std::string Shown(std::string_view rest) {
  const char c = rest.empty() ? '\0' : rest.front();
  return absl::ascii_isprint(c)
           ? std::string(1, c)
           : absl::StrFormat("0x%02x", static_cast<uint8_t>(c));
}

}  // namespace

std::string_view BearerToken(std::string_view header) {
  if (header.empty()) {
    return {};
  }
  if (header.size() < kBearerScheme.size() ||
      !absl::EqualsIgnoreCase(header.substr(0, kBearerScheme.size()),
                              kBearerScheme)) {
    SDB_INFO(GENERAL,
             "malformed OAuth bearer token: client response "
             "indicated a non-Bearer authentication scheme");
    return {};
  }
  auto token = header.substr(kBearerScheme.size());
  while (token.starts_with(' ')) {
    token.remove_prefix(1);
  }
  const auto span = token.find_first_not_of(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~+/");
  if (token.empty() ||
      (span != std::string_view::npos &&
       token.find_first_not_of('=', span) != std::string_view::npos)) {
    SDB_INFO(GENERAL, "malformed OAuth bearer token: ",
             token.empty() ? "bearer token is empty"
                           : "bearer token is not in the correct format");
    return {};
  }
  return token;
}

std::chrono::seconds KeySetLifetime(
  std::optional<std::string_view> cache_control) {
  constexpr std::string_view kMaxAge = "max-age=";
  constexpr uint64_t kLongestDelta = uint64_t{1} << 31;
  if (!cache_control) {
    return kKeySetLifetime;
  }
  std::optional<uint64_t> max_age;
  for (const std::string_view part : absl::StrSplit(*cache_control, ',')) {
    auto directive = absl::StripAsciiWhitespace(part);
    if (absl::EqualsIgnoreCase(directive, "no-cache") ||
        absl::EqualsIgnoreCase(directive, "no-store")) {
      return kKeyRefreshInterval;
    }
    if (max_age || !absl::StartsWithIgnoreCase(directive, kMaxAge)) {
      continue;
    }
    directive.remove_prefix(kMaxAge.size());
    if (directive.size() > 1 && directive.front() == '"' &&
        directive.back() == '"') {
      directive = directive.substr(1, directive.size() - 2);
    }
    uint64_t seconds = 0;
    const auto* end = directive.data() + directive.size();
    const auto parsed = fast_float::from_chars(directive.data(), end, seconds);
    if (parsed.ptr != end || (parsed.ec != std::errc{} &&
                              parsed.ec != std::errc::result_out_of_range)) {
      return kKeyRefreshInterval;
    }
    max_age = parsed.ec == std::errc{} ? std::min(seconds, kLongestDelta)
                                       : kLongestDelta;
  }
  if (!max_age) {
    return kKeySetLifetime;
  }
  return std::max(kKeyRefreshInterval,
                  std::chrono::seconds{static_cast<int64_t>(*max_age)});
}

namespace {

struct KeyFree {
  void operator()(EVP_PKEY* key) const noexcept { EVP_PKEY_free(key); }
};

using Key = std::unique_ptr<EVP_PKEY, KeyFree>;

struct Jwk {
  std::string kid;
  std::string alg;
  Key key;
  std::string secret;
};

struct Provider {
  std::string issuer;
  std::vector<Jwk> keys;
  std::chrono::steady_clock::time_point expires =
    std::chrono::steady_clock::time_point::max();
};

struct Document {
  std::string body;
  std::chrono::seconds lifetime = kKeySetLifetime;
};

bool SecureUrl(std::string_view url) {
  const auto parsed = ada::parse<ada::url_aggregator>(url);
  if (!parsed) {
    return false;
  }
  if (parsed->get_protocol() == "https:") {
    return true;
  }
  std::string_view host = parsed->get_hostname();
  if (host.starts_with('[')) {
    host = host.substr(1, host.size() - 2);
  }
  asio_ns::error_code ec;
  const auto address = asio_ns::ip::make_address(host, ec);
  return parsed->get_protocol() == "http:" &&
         (host == "localhost" || (!ec && address.is_loopback()));
}

Document Fetch(const std::string& url) {
  if (!SecureUrl(url)) {
    SDB_INFO(GENERAL, "could not fetch \"", url,
             "\": OAuth documents are fetched only over https");
    return {};
  }
  duckdb::RuntimeFileOpener opener;
  auto options = irs::http::ReadOptions(&opener);
  options.retry_throttled = false;
  auto response = irs::http::Fetch({.url = url}, options);
  if (response.status == 0) {
    SDB_INFO(GENERAL, "could not fetch \"", url, "\": ", response.error);
    return {};
  }
  if (response.status != 200) {
    SDB_INFO(GENERAL, "could not fetch \"", url, "\": HTTP status ",
             response.status);
    return {};
  }
  return {
    .body = std::move(response.body),
    .lifetime = KeySetLifetime(response.Find("Cache-Control")),
  };
}

Key FromParams(const char* type, OSSL_PARAM* params) {
  EVP_PKEY_CTX* context = EVP_PKEY_CTX_new_from_name(nullptr, type, nullptr);
  absl::Cleanup release = [&] { EVP_PKEY_CTX_free(context); };
  EVP_PKEY* key = nullptr;
  if (!context || EVP_PKEY_fromdata_init(context) != 1 ||
      EVP_PKEY_fromdata(context, &key, EVP_PKEY_PUBLIC_KEY, params) != 1) {
    return {};
  }
  return Key{key};
}

Key RsaKey(std::string_view n, std::string_view e) {
  std::string modulus;
  std::string exponent;
  if (!absl::WebSafeBase64Unescape(n, &modulus) ||
      !absl::WebSafeBase64Unescape(e, &exponent)) {
    return {};
  }
  BIGNUM* big_n = BN_bin2bn(reinterpret_cast<const uint8_t*>(modulus.data()),
                            static_cast<int>(modulus.size()), nullptr);
  BIGNUM* big_e = BN_bin2bn(reinterpret_cast<const uint8_t*>(exponent.data()),
                            static_cast<int>(exponent.size()), nullptr);
  OSSL_PARAM_BLD* builder = OSSL_PARAM_BLD_new();
  OSSL_PARAM* params = nullptr;
  absl::Cleanup release = [&] {
    OSSL_PARAM_free(params);
    OSSL_PARAM_BLD_free(builder);
    BN_free(big_n);
    BN_free(big_e);
  };
  if (!big_n || !big_e || !builder ||
      OSSL_PARAM_BLD_push_BN(builder, OSSL_PKEY_PARAM_RSA_N, big_n) != 1 ||
      OSSL_PARAM_BLD_push_BN(builder, OSSL_PKEY_PARAM_RSA_E, big_e) != 1 ||
      !(params = OSSL_PARAM_BLD_to_param(builder))) {
    return {};
  }
  return FromParams("RSA", params);
}

Key EcKey(std::string_view curve, std::string_view x, std::string_view y) {
  std::string point{"\x04"};
  std::string coordinate;
  if (curve != "P-256" && curve != "P-384" && curve != "P-521") {
    return {};
  }
  if (!absl::WebSafeBase64Unescape(x, &coordinate)) {
    return {};
  }
  point += coordinate;
  if (!absl::WebSafeBase64Unescape(y, &coordinate)) {
    return {};
  }
  point += coordinate;
  std::string group{curve};
  OSSL_PARAM params[] = {
    OSSL_PARAM_construct_utf8_string(OSSL_PKEY_PARAM_GROUP_NAME, group.data(),
                                     0),
    OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_PUB_KEY, point.data(),
                                      point.size()),
    OSSL_PARAM_construct_end(),
  };
  return FromParams("EC", params);
}

Key EdKey(std::string_view curve, std::string_view x) {
  std::string raw;
  if (curve != "Ed25519" || !absl::WebSafeBase64Unescape(x, &raw)) {
    return {};
  }
  return Key{EVP_PKEY_new_raw_public_key(
    EVP_PKEY_ED25519, nullptr, reinterpret_cast<const uint8_t*>(raw.data()),
    raw.size())};
}

struct Text {
  std::string value;
};

template<typename Context>
  requires requires(Context ctx) { ctx.io().Type(); }
void SerdeRead(Context ctx, Text& text) {
  auto& json = ctx.io();
  text.value.clear();
  if (json.Type() == utils::JsonSource::JsonType::string) {
    text.value = json.ReadStringView();
  }
}

struct Number {
  std::optional<double> value;
};

template<typename Context>
  requires requires(Context ctx) { ctx.io().Type(); }
void SerdeRead(Context ctx, Number& number) {
  auto& json = ctx.io();
  number.value.reset();
  if (json.Type() == utils::JsonSource::JsonType::number) {
    number.value = json.ReadDouble();
  }
}

struct Names {
  std::vector<std::string> values;
};

template<typename Context>
  requires requires(Context ctx) { ctx.io().Type(); }
void SerdeRead(Context ctx, Names& names) {
  auto& json = ctx.io();
  names.values.clear();
  const auto type = json.Type();
  if (type == utils::JsonSource::JsonType::string) {
    names.values.push_back(json.ReadString());
  } else if (type == utils::JsonSource::JsonType::array) {
    json.ForEachListElement([&] {
      if (json.Type() == utils::JsonSource::JsonType::string) {
        names.values.push_back(json.ReadString());
      }
    });
  }
}

struct DiscoveryDocument {
  Text issuer;
  Text jwks_uri;
};

struct WebKey {
  Text kty;
  Text kid;
  Text use;
  Text alg;
  Text n;
  Text e;
  Text crv;
  Text x;
  Text y;
  Text k;
};

struct KeyEntry {
  WebKey key;
};

template<typename Context>
  requires requires(Context ctx) { ctx.io().Type(); }
void SerdeRead(Context ctx, KeyEntry& entry) {
  auto& json = ctx.io();
  if (json.Type() == utils::JsonSource::JsonType::object) {
    irs::utils::ReadObject(json, entry.key);
  }
}

struct WebKeySet {
  std::optional<std::vector<KeyEntry>> keys;
};

struct TokenClaims {
  Text iss;
  Names aud;
  Number exp;
  Number nbf;
  Names scope;
  Names scp;
};

template<typename T>
bool ReadJson(utils::JsonParser& json, std::string_view text, T& out) {
  if (json.Parse(text) != simdjson::SUCCESS) {
    return false;
  }
  try {
    utils::JsonSource source{json.Document()};
    irs::utils::ReadObject(source, out);
    return true;
  } catch (const std::exception&) {
    return false;
  }
}

template<typename F>
bool ForEachField(simdjson::ondemand::document& doc, F&& read) {
  simdjson::ondemand::object object;
  if (doc.get_object().get(object) != simdjson::SUCCESS) {
    return false;
  }
  for (auto field : object) {
    std::string_view key;
    simdjson::ondemand::value value;
    if (field.unescaped_key().get(key) != simdjson::SUCCESS ||
        field.value().get(value) != simdjson::SUCCESS) {
      return false;
    }
    read(key, value);
  }
  return true;
}

void ReadText(simdjson::ondemand::value& value, std::string& out) {
  std::string_view text;
  if (value.get_string().get(text) == simdjson::SUCCESS) {
    out = text;
  } else {
    out.clear();
  }
}

std::vector<std::string> Identities(simdjson::ondemand::document& doc,
                                    std::string_view claim) {
  std::vector<std::string> identities;
  const bool read = ForEachField(
    doc, [&](std::string_view key, simdjson::ondemand::value& value) {
      if (key != claim) {
        return;
      }
      identities.clear();
      std::string_view text;
      if (value.get_string().get(text) == simdjson::SUCCESS) {
        if (!text.empty()) {
          identities.emplace_back(text);
        }
        return;
      }
      simdjson::ondemand::array list;
      if (value.get_array().get(list) != simdjson::SUCCESS) {
        return;
      }
      for (auto item : list) {
        if (item.get_string().get(text) == simdjson::SUCCESS && !text.empty()) {
          identities.emplace_back(text);
        }
      }
    });
  if (!read) {
    identities.clear();
  }
  return identities;
}

const EVP_MD* ShaDigest(std::string_view bits) {
  return bits == "256"   ? EVP_sha256()
         : bits == "384" ? EVP_sha384()
         : bits == "512" ? EVP_sha512()
                         : nullptr;
}

bool SignsWith(std::string_view type, std::string_view curve,
               std::string_view algorithm) {
  const auto family = algorithm.substr(0, 2);
  const bool digest = algorithm.size() == 5 && ShaDigest(algorithm.substr(2));
  if (type == "RSA") {
    return digest && (family == "RS" || family == "PS");
  }
  if (type == "EC") {
    return (algorithm == "ES256" && curve == "P-256") ||
           (algorithm == "ES384" && curve == "P-384") ||
           (algorithm == "ES512" && curve == "P-521");
  }
  if (type == "OKP") {
    return algorithm == "EdDSA";
  }
  return type == "oct" && digest && family == "HS";
}

bool ParseKeys(std::string_view jwks, bool secrets, std::vector<Jwk>& keys) {
  utils::JsonParser json;
  WebKeySet set;
  if (jwks.empty() || !ReadJson(json, jwks, set) || !set.keys) {
    return false;
  }
  for (const auto& [entry] : *set.keys) {
    const auto& type = entry.kty.value;
    const auto& curve = entry.crv.value;
    const auto& use = entry.use.value;
    const auto& algorithm = entry.alg.value;
    if ((!use.empty() && use != "sig") ||
        (!algorithm.empty() && !SignsWith(type, curve, algorithm))) {
      continue;
    }
    Key key;
    std::string secret;
    if (type == "RSA") {
      if (!entry.n.value.empty() && !entry.e.value.empty()) {
        key = RsaKey(entry.n.value, entry.e.value);
      }
    } else if (type == "EC") {
      if (!curve.empty() && !entry.x.value.empty() && !entry.y.value.empty()) {
        key = EcKey(curve, entry.x.value, entry.y.value);
      }
    } else if (type == "OKP") {
      if (!curve.empty() && !entry.x.value.empty()) {
        key = EdKey(curve, entry.x.value);
      }
    } else if (type == "oct" && secrets && !entry.k.value.empty()) {
      std::ignore = absl::WebSafeBase64Unescape(entry.k.value, &secret);
    }
    if (key || !secret.empty()) {
      keys.emplace_back(entry.kid.value, algorithm, std::move(key),
                        std::move(secret));
    }
  }
  return true;
}

std::shared_ptr<const Provider> LoadProvider(const hba::OauthOptions& options) {
  const bool well_known = options.issuer.contains("/.well-known/");
  const auto discovery_url =
    well_known
      ? options.issuer
      : absl::StrCat(options.issuer, "/.well-known/openid-configuration");
  const auto discovery = Fetch(discovery_url);
  utils::JsonParser json;
  DiscoveryDocument document;
  auto& issuer = document.issuer.value;
  const auto& jwks_uri = document.jwks_uri.value;
  if (discovery.body.empty() || !ReadJson(json, discovery.body, document) ||
      issuer.empty() || jwks_uri.empty()) {
    SDB_INFO(GENERAL, "OAuth discovery document \"", discovery_url,
             "\" does not name an issuer and a jwks_uri");
    return nullptr;
  }
  if (!well_known && issuer != options.issuer) {
    SDB_INFO(GENERAL, "OAuth discovery document \"", discovery_url,
             "\" names issuer \"", issuer, "\"");
    return nullptr;
  }
  auto provider = std::make_shared<Provider>();
  provider->issuer = std::move(issuer);
  const auto jwks = Fetch(jwks_uri);
  if (!ParseKeys(jwks.body, false, provider->keys)) {
    SDB_INFO(GENERAL, "OAuth key set \"", jwks_uri, "\" has no keys");
    return nullptr;
  }
  provider->expires = std::chrono::steady_clock::now() + jwks.lifetime;
  return provider;
}

std::shared_ptr<const Provider> LoadJwtKeys(const hba::JwtOptions& options) {
  const bool file = options.jwks_url.empty();
  Document jwks;
  if (!file) {
    jwks = Fetch(options.jwks_url);
  } else {
    auto error = ReadAuthConfig("JWT key set", options.jwks_path, jwks.body);
    if (!error.empty()) {
      SDB_INFO(GENERAL, ToUtf8(std::move(error)));
      return nullptr;
    }
    jwks.body = ToUtf8(std::move(jwks.body));
  }
  auto provider = std::make_shared<Provider>();
  if (!ParseKeys(jwks.body, file, provider->keys)) {
    SDB_INFO(GENERAL, "JWT key set \"",
             file ? ToUtf8(options.jwks_path) : options.jwks_url,
             "\" has no keys");
    return nullptr;
  }
  if (!file) {
    provider->expires = std::chrono::steady_clock::now() + jwks.lifetime;
  }
  return provider;
}

using Loader = std::function<std::shared_ptr<const Provider>()>;

struct ProviderEntry {
  std::shared_ptr<const Provider> provider;
  std::optional<std::chrono::steady_clock::time_point> loaded;
  uint64_t version = 0;
  bool idle = true;
};

struct Providers {
  absl::Mutex mutex;
  irs::containers::NodeHashMap<std::string, ProviderEntry> by_source
    ABSL_GUARDED_BY(mutex);
  size_t refreshes ABSL_GUARDED_BY(mutex) = 0;
  bool stopping ABSL_GUARDED_BY(mutex) = false;
  std::shared_ptr<duckdb::SchedulerAccount> account ABSL_GUARDED_BY(mutex);
};

Providers& GetProviders() {
  static absl::NoDestructor<Providers> providers;
  return *providers;
}

void Store(ProviderEntry& entry, uint64_t version,
           std::shared_ptr<const Provider> loaded) {
  entry.idle = true;
  if (loaded) {
    entry.provider = std::move(loaded);
    entry.version = version;
  }
}

bool Lasts(const Provider& provider,
           std::chrono::steady_clock::time_point now) {
  SDB_IF_FAILURE("key_set_lifetime_ends") { return false; }
  return now < provider.expires;
}

bool FetchedLately(const ProviderEntry& entry,
                   std::chrono::steady_clock::time_point now) {
  SDB_IF_FAILURE("key_set_lifetime_ends") { return false; }
  return entry.loaded && now - *entry.loaded < kKeyRefreshInterval;
}

void RefreshInBackground(ProviderEntry& entry, uint64_t version, Loader load,
                         std::shared_ptr<duckdb::SchedulerAccount> account) {
  irs::AsyncRuntime::Get()
    .Run(
      [&entry, version, load = std::move(load), account = std::move(account)] {
        std::shared_ptr<const Provider> loaded;
        {
          duckdb::TaskScheduler::InterruptScope scope{account};
          try {
            loaded = load();
          } catch (const std::exception& ex) {
            SDB_INFO(GENERAL, "could not fetch a key set again: ", ex.what());
          }
        }
        auto& providers = GetProviders();
        absl::MutexLock lock{&providers.mutex};
        Store(entry, version, std::move(loaded));
        --providers.refreshes;
      })
    .Detach();
}

std::shared_ptr<const Provider> GetProvider(
  std::string_view source, uint64_t version, bool refresh,
  absl::FunctionRef<Loader()> loader) {
  auto& providers = GetProviders();
  ProviderEntry* entry = nullptr;
  std::shared_ptr<const Provider> cached;
  std::shared_ptr<duckdb::SchedulerAccount> account;
  {
    absl::MutexLock lock{&providers.mutex};
    entry = &providers.by_source[source];
    const auto current = [&] {
      return entry->version == version ? entry->provider : nullptr;
    };
    cached = current();
    auto now = std::chrono::steady_clock::now();
    if (cached && !refresh) {
      if (Lasts(*cached, now) || !entry->idle || FetchedLately(*entry, now) ||
          providers.stopping) {
        return cached;
      }
      if (!providers.account) {
        providers.account = irs::Runtime::Get().Scheduler().CreateAccount(
          duckdb::SchedulerClass::BACKGROUND);
      }
      account = providers.account;
      ++providers.refreshes;
    } else {
      if (cached && !entry->idle) {
        return cached;
      }
      if (!entry->idle) {
        duckdb::TaskScheduler::BlockingScope blocking;
        providers.mutex.Await(absl::Condition(&entry->idle));
      }
      cached = current();
      now = std::chrono::steady_clock::now();
      if ((cached && !refresh && Lasts(*cached, now)) ||
          (entry->version == version && FetchedLately(*entry, now))) {
        return cached;
      }
    }
    entry->idle = false;
    entry->loaded = now;
  }
  if (account) {
    RefreshInBackground(*entry, version, loader(), std::move(account));
    return cached;
  }
  std::shared_ptr<const Provider> loaded;
  absl::Cleanup finish = [&] {
    absl::MutexLock lock{&providers.mutex};
    Store(*entry, version, loaded);
  };
  {
    duckdb::TaskScheduler::InterruptScope held;
    loaded = loader()();
  }
  return loaded ? loaded : cached;
}

bool VerifyHmac(const Jwk& jwk, std::string_view algorithm,
                std::string_view input, std::string_view signature) {
  const auto* digest = ShaDigest(algorithm.substr(2));
  uint8_t mac[EVP_MAX_MD_SIZE];
  unsigned size = 0;
  return digest && !jwk.secret.empty() &&
         HMAC(digest, jwk.secret.data(), static_cast<int>(jwk.secret.size()),
              reinterpret_cast<const uint8_t*>(input.data()), input.size(), mac,
              &size) &&
         irs::pg::ConstantTimeEqual(
           {mac, size}, {reinterpret_cast<const uint8_t*>(signature.data()),
                         signature.size()});
}

bool VerifySignature(const Jwk& jwk, std::string_view algorithm,
                     std::string_view input, std::string_view signature) {
  if (algorithm.size() == 5 && algorithm.starts_with("HS")) {
    return VerifyHmac(jwk, algorithm, input, signature);
  }
  EVP_PKEY* key = jwk.key.get();
  if (!key) {
    return false;
  }
  const int type = EVP_PKEY_get_base_id(key);
  const EVP_MD* digest = nullptr;
  int padding = 0;
  std::string der;
  if (algorithm == "EdDSA") {
    if (type != EVP_PKEY_ED25519) {
      return false;
    }
  } else {
    if (algorithm.size() != 5) {
      return false;
    }
    digest = ShaDigest(algorithm.substr(2));
    const auto family = algorithm.substr(0, 2);
    if (!digest) {
      return false;
    }
    if (family == "RS" || family == "PS") {
      if (type != EVP_PKEY_RSA) {
        return false;
      }
      padding = family == "RS" ? RSA_PKCS1_PADDING : RSA_PKCS1_PSS_PADDING;
    } else if (family == "ES") {
      const size_t half = signature.size() / 2;
      if (type != EVP_PKEY_EC || signature.size() % 2 != 0 ||
          half != static_cast<size_t>((EVP_PKEY_get_bits(key) + 7) / 8)) {
        return false;
      }
      const auto* bytes = reinterpret_cast<const uint8_t*>(signature.data());
      ECDSA_SIG* pair = ECDSA_SIG_new();
      absl::Cleanup release = [&] { ECDSA_SIG_free(pair); };
      BIGNUM* r = BN_bin2bn(bytes, static_cast<int>(half), nullptr);
      BIGNUM* s = BN_bin2bn(bytes + half, static_cast<int>(half), nullptr);
      if (!pair || !r || !s || ECDSA_SIG_set0(pair, r, s) != 1) {
        BN_free(r);
        BN_free(s);
        return false;
      }
      der.resize(static_cast<size_t>(i2d_ECDSA_SIG(pair, nullptr)));
      auto* out = reinterpret_cast<uint8_t*>(der.data());
      i2d_ECDSA_SIG(pair, &out);
      signature = der;
    } else {
      return false;
    }
  }
  EVP_MD_CTX* context = EVP_MD_CTX_new();
  absl::Cleanup release = [&] { EVP_MD_CTX_free(context); };
  EVP_PKEY_CTX* key_context = nullptr;
  if (!context ||
      EVP_DigestVerifyInit(context, &key_context, digest, nullptr, key) != 1 ||
      (padding != 0 &&
       EVP_PKEY_CTX_set_rsa_padding(key_context, padding) != 1) ||
      (padding == RSA_PKCS1_PSS_PADDING &&
       EVP_PKEY_CTX_set_rsa_pss_saltlen(key_context, RSA_PSS_SALTLEN_DIGEST) !=
         1)) {
    return false;
  }
  return EVP_DigestVerify(
           context, reinterpret_cast<const uint8_t*>(signature.data()),
           signature.size(), reinterpret_cast<const uint8_t*>(input.data()),
           input.size()) == 1;
}

bool HasAudience(const TokenClaims& claims, std::string_view audience) {
  return absl::c_linear_search(claims.aud.values, audience);
}

bool HasScopes(const TokenClaims& claims, std::string_view required) {
  std::vector<std::string_view> granted;
  for (const auto& value :
       claims.scope.values.empty() ? claims.scp.values : claims.scope.values) {
    for (const std::string_view scope :
         absl::StrSplit(value, ' ', absl::SkipEmpty())) {
      granted.push_back(scope);
    }
  }
  for (const std::string_view scope :
       absl::StrSplit(required, ' ', absl::SkipEmpty())) {
    if (!absl::c_linear_search(granted, scope)) {
      return false;
    }
  }
  return true;
}

}  // namespace

std::string_view ParseOauthBearer(std::string_view message) {
  if (message.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("The message is empty."));
  }
  if (message.contains('\0')) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("Message length does not match input length."));
  }
  auto rest = message;
  switch (rest.front()) {
    case 'p':
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("malformed OAUTHBEARER message"),
        ERR_DETAIL("The server does not support channel binding for OAuth, "
                   "but the client message includes channel binding data."));
    case 'y':
    case 'n':
      rest.remove_prefix(1);
      if (!rest.starts_with(',')) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                        ERR_MSG("malformed OAUTHBEARER message"),
                        ERR_DETAIL("Comma expected, but found character \"",
                                   Shown(rest), "\"."));
      }
      rest.remove_prefix(1);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("malformed OAUTHBEARER message"),
        ERR_DETAIL("Unexpected channel-binding flag \"", Shown(rest), "\"."));
  }
  if (rest.starts_with('a')) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("client uses authorization identity, but it is "
                            "not supported"));
  }
  if (!rest.starts_with(',')) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("Unexpected attribute \"", Shown(rest),
                               "\" in client-first-message."));
  }
  rest.remove_prefix(1);
  if (!rest.starts_with(kKvSep)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("Key-value separator expected, but found "
                               "character \"",
                               Shown(rest), "\"."));
  }
  rest.remove_prefix(1);
  bool found = false;
  std::string_view auth;
  for (;;) {
    if (rest.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("malformed OAUTHBEARER message"),
        ERR_DETAIL("Message did not contain a final terminator."));
    }
    const auto end = rest.find(kKvSep);
    if (end == std::string_view::npos) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("malformed OAUTHBEARER message"),
        ERR_DETAIL("Message contains an unterminated key/value pair."));
    }
    if (end == 0) {
      rest.remove_prefix(1);
      break;
    }
    const auto pair = rest.substr(0, end);
    const auto eq = pair.find('=');
    if (eq == std::string_view::npos) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("malformed OAUTHBEARER message"),
                      ERR_DETAIL("Message contains a key without a value."));
    }
    const auto key = pair.substr(0, eq);
    const auto value = pair.substr(eq + 1);
    if (key.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("malformed OAUTHBEARER message"),
                      ERR_DETAIL("Message contains an empty key name."));
    }
    if (!absl::c_all_of(key, absl::ascii_isalpha)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("malformed OAUTHBEARER message"),
                      ERR_DETAIL("Message contains an invalid key name."));
    }
    if (!absl::c_all_of(value, [](char c) {
          return (c >= 0x21 && c <= 0x7E) || c == ' ' || c == '\t' ||
                 c == '\r' || c == '\n';
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("malformed OAUTHBEARER message"),
                      ERR_DETAIL("Message contains an invalid value."));
    }
    if (key == "auth") {
      if (found) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                        ERR_MSG("malformed OAUTHBEARER message"),
                        ERR_DETAIL("Message contains multiple auth values."));
      }
      found = true;
      auth = value;
    }
    rest.remove_prefix(end + 1);
  }
  if (!found) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("Message does not contain an auth value."));
  }
  if (!rest.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("Message contains additional data after the "
                               "final terminator."));
  }
  return auth;
}

std::string OauthErrorChallenge(const hba::OauthOptions& options) {
  utils::JsonBuilder json;
  json.AppendRaw(R"({ "status": "invalid_token", "openid-configuration": )");
  json.AppendQuoted(
    options.issuer.contains("/.well-known/")
      ? options.issuer
      : absl::StrCat(options.issuer, "/.well-known/openid-configuration"));
  json.AppendRaw(R"(, "scope": )");
  json.AppendQuoted(options.scope);
  json.AppendRaw(" }");
  return std::string{json.View()};
}

namespace {

struct TokenRules {
  std::string_view what;
  absl::FunctionRef<std::shared_ptr<const Provider>(bool refresh)> keys;
  absl::FunctionRef<bool(std::string_view issuer, const Provider& provider)>
    issuer;
  absl::FunctionRef<bool(const TokenClaims& claims)> audience;
  std::string_view scope;
  std::string_view identity;
};

bool SplitToken(std::string_view token, std::string_view& signed_part,
                std::string& header, std::string& payload,
                std::string& signature) {
  const std::vector<std::string_view> parts = absl::StrSplit(token, '.');
  if (parts.size() != 3 || !absl::WebSafeBase64Unescape(parts[0], &header) ||
      !absl::WebSafeBase64Unescape(parts[1], &payload) ||
      !absl::WebSafeBase64Unescape(parts[2], &signature)) {
    return false;
  }
  signed_part = token.substr(0, parts[0].size() + 1 + parts[1].size());
  return true;
}

VerifiedToken Verify(const TokenRules& rules, std::string_view token) {
  if (token.empty()) {
    return {};
  }
  const auto reject = [&](std::string_view reason) {
    SDB_INFO(GENERAL, rules.what, " rejected: ", reason);
    return VerifiedToken{};
  };
  std::string_view input;
  std::string header;
  std::string payload;
  std::string signature;
  if (!SplitToken(token, input, header, payload, signature)) {
    return reject("not a signed JWT");
  }
  utils::JsonParser json;
  std::string algorithm;
  std::string key_id;
  bool critical = false;
  if (json.Parse(header) != simdjson::SUCCESS ||
      !ForEachField(
        json.Document(),
        [&](std::string_view key, simdjson::ondemand::value& value) {
          if (key == "alg") {
            ReadText(value, algorithm);
          } else if (key == "kid") {
            ReadText(value, key_id);
          } else if (key == "crit") {
            critical = true;
          }
        }) ||
      algorithm.empty()) {
    return reject("the token header names no algorithm");
  }
  if (critical) {
    return reject("the token header names critical extensions");
  }
  const auto candidate = [&](const Jwk& jwk) {
    return (key_id.empty() || jwk.kid == key_id) &&
           (jwk.alg.empty() || jwk.alg == algorithm);
  };
  auto provider = rules.keys(false);
  if (!provider || !absl::c_any_of(provider->keys, candidate)) {
    provider = rules.keys(true);
  }
  if (!provider) {
    return reject("the signing keys are unavailable");
  }
  if (!absl::c_any_of(provider->keys, [&](const Jwk& jwk) {
        return candidate(jwk) &&
               VerifySignature(jwk, algorithm, input, signature);
      })) {
    return reject("the signature does not verify");
  }
  TokenClaims claims;
  if (!ReadJson(json, payload, claims)) {
    return reject("the token payload is malformed");
  }
  const double now = std::chrono::duration<double>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();
  const auto& expires = claims.exp.value;
  const auto& not_before = claims.nbf.value;
  if (claims.iss.value.empty() || !rules.issuer(claims.iss.value, *provider)) {
    return reject("the token is from another issuer");
  }
  if (!rules.audience(claims)) {
    return reject("the token is for another audience");
  }
  if (!expires || *expires <= now) {
    return reject("the token has expired");
  }
  if (not_before && *not_before > now) {
    return reject("the token is not valid yet");
  }
  if (!HasScopes(claims, rules.scope)) {
    return reject("the token lacks a required scope");
  }
  json.Document().rewind();
  auto identities = Identities(json.Document(), rules.identity);
  if (identities.empty()) {
    return reject(absl::StrCat("the token has no \"", rules.identity,
                               "\" claim with a name"));
  }
  const double expires_us = *expires * 1'000'000;
  return {
    .identities = std::move(identities),
    .expires = expires_us < 0x1p63 ? static_cast<int64_t>(expires_us)
                                   : std::numeric_limits<int64_t>::max(),
    .claims = std::move(payload),
  };
}

}  // namespace

VerifiedToken ValidateBearer(const hba::OauthOptions& options,
                             std::string_view token) {
  return Verify(
    {
      .what = "OAuth bearer token",
      .keys =
        [&](bool refresh) {
          return GetProvider(options.issuer, 0, refresh, [&] {
            return Loader{[options] { return LoadProvider(options); }};
          });
        },
      .issuer =
        [](std::string_view issuer, const Provider& provider) {
          return issuer == provider.issuer;
        },
      .audience =
        [&](const TokenClaims& claims) {
          return options.audience.empty() ||
                 HasAudience(claims, options.audience);
        },
      .scope = options.scope,
      .identity = "sub",
    },
    token);
}

VerifiedToken ValidateJwt(const hba::JwtOptions& options,
                          std::string_view token) {
  const bool file = options.jwks_url.empty();
  const auto source =
    absl::StrCat("jwks ", file ? options.jwks_path : options.jwks_url);
  const uint64_t version =
    file ? gPublishedRules.load(std::memory_order_acquire) : 0;
  return Verify(
    {
      .what = "JWT",
      .keys =
        [&](bool refresh) {
          return GetProvider(source, version, refresh, [&] {
            return Loader{[options] { return LoadJwtKeys(options); }};
          });
        },
      .issuer =
        [&](std::string_view issuer, const Provider&) {
          return absl::c_linear_search(options.issuers, issuer);
        },
      .audience =
        [&](const TokenClaims& claims) {
          return absl::c_any_of(options.audiences,
                                [&](const std::string& audience) {
                                  return HasAudience(claims, audience);
                                });
        },
      .identity = options.matching_claim_key,
    },
    token);
}

std::vector<std::string> UnverifiedIdentities(std::string_view token,
                                              std::string_view claim) {
  std::string_view input;
  std::string header;
  std::string payload;
  std::string signature;
  utils::JsonParser json;
  if (!SplitToken(token, input, header, payload, signature) ||
      json.Parse(payload) != simdjson::SUCCESS) {
    return {};
  }
  return Identities(json.Document(), claim);
}

void StopKeySetRefreshes() {
  auto& providers = GetProviders();
  std::shared_ptr<duckdb::SchedulerAccount> account;
  {
    absl::MutexLock lock{&providers.mutex};
    providers.stopping = true;
    account = providers.account;
  }
  if (account) {
    account->interrupts.Interrupt();
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&providers.mutex};
  providers.mutex.Await(absl::Condition(
    +[](size_t* refreshes) { return *refreshes == 0; }, &providers.refreshes));
  providers.account.reset();
}

}  // namespace sdb::network::pg
