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

#include "iresearch/cloud/gcp/credentials.hpp"

#include <absl/base/no_destructor.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/synchronization/mutex.h>
#include <sys/stat.h>

#include <cerrno>
#include <cstring>
#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/json.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <tuple>

namespace irs::gcp {
namespace {

constexpr int64_t kAssertionLifetime = 3600;

void AppendJsonString(std::string& out, std::string_view value) {
  out += '"';
  for (const char c : value) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      default:
        out += c;
    }
  }
  out += '"';
}

http::Options Defaults() { return cloud::TokenOptions(http::Options{}); }

class ServiceAccount final : public cloud::TokenSource {
 public:
  ServiceAccount(ServiceAccountKey key, std::string scope,
                 const http::Options& base)
    : _key{std::move(key)},
      _scope{std::move(scope)},
      _options{cloud::TokenOptions(base)} {
    if (_key.token_uri.empty()) {
      _key.token_uri = kTokenUri;
    }
  }

 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto now = cloud::UnixNow();
    std::string header = R"({"alg":"RS256","typ":"JWT")";
    if (!_key.private_key_id.empty()) {
      header += R"(,"kid":)";
      AppendJsonString(header, _key.private_key_id);
    }
    header += '}';
    std::string claims = R"({"iss":)";
    AppendJsonString(claims, _key.email);
    claims += R"(,"scope":)";
    AppendJsonString(claims, _scope);
    claims += R"(,"aud":)";
    AppendJsonString(claims, _key.token_uri);
    absl::StrAppend(&claims, R"(,"iat":)", now, R"(,"exp":)",
                    now + kAssertionLifetime, "}");
    auto assertion =
      absl::StrCat(cloud::Base64Url(header), ".", cloud::Base64Url(claims));
    const auto signature = cloud::SignRs256(_key.private_key, assertion);
    absl::StrAppend(&assertion, ".", cloud::Base64Url(signature));
    const auto body = absl::StrCat(
      "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&"
      "assertion=",
      assertion);
    return cloud::ParseToken(
      cloud::Post(_options, _key.token_uri, "application/x-www-form-urlencoded",
                  body, {}),
      absl::StrCat("the Google token endpoint for ", _key.email),
      "access_token");
  }

 private:
  ServiceAccountKey _key;
  std::string _scope;
  http::Options _options;
};

class AuthorizedUser final : public cloud::TokenSource {
 public:
  AuthorizedUser(std::string client_id, std::string client_secret,
                 std::string refresh_token, std::string token_uri,
                 const http::Proxy& proxy)
    : _client_id{std::move(client_id)},
      _client_secret{std::move(client_secret)},
      _refresh_token{std::move(refresh_token)},
      _token_uri{token_uri.empty() ? std::string{kTokenUri}
                                   : std::move(token_uri)},
      _options{Defaults()} {
    _options.proxy = proxy;
  }

 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto body = absl::StrCat(
      "grant_type=refresh_token&client_id=", cloud::FormEncode(_client_id),
      "&client_secret=", cloud::FormEncode(_client_secret),
      "&refresh_token=", cloud::FormEncode(_refresh_token));
    return cloud::ParseToken(
      cloud::Post(_options, _token_uri, "application/x-www-form-urlencoded",
                  body, {}),
      "the Google token endpoint for the application default credentials",
      "access_token");
  }

 private:
  std::string _client_id;
  std::string _client_secret;
  std::string _refresh_token;
  std::string _token_uri;
  http::Options _options;
};

class Metadata final : public cloud::TokenSource {
 public:
  explicit Metadata(std::string scope) : _scope{std::move(scope)} {}

 protected:
  std::optional<cloud::Token> Fetch() final {
    auto host = cloud::Env("GCE_METADATA_HOST");
    if (host.empty()) {
      host = "metadata.google.internal";
    }
    auto url = absl::StrCat(
      "http://", host,
      "/computeMetadata/v1/instance/service-accounts/default/token");
    if (_scope != kScope) {
      absl::StrAppend(
        &url, "?scopes=",
        cloud::FormEncode(absl::StrReplaceAll(_scope, {{" ", ","}})));
    }
    auto options = Defaults();
    options.connect_timeout = std::chrono::seconds{1};
    options.retries = 1;
    const http::Header flavor[] = {{"Metadata-Flavor", "Google"}};
    auto response = cloud::Get(options, url, flavor);
    if (response.status == 0) {
      return std::nullopt;
    }
    return cloud::ParseToken(response, "the GCE metadata server",
                             "access_token");
  }

 private:
  std::string _scope;
};

}  // namespace

std::shared_ptr<cloud::TokenSource> FromKey(ServiceAccountKey key,
                                            std::string_view scope,
                                            const http::Options& base) {
  if (key.email.empty() || key.private_key.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Google service account credentials need "
                            "client_email and private_key"));
  }
  return std::make_shared<ServiceAccount>(std::move(key), std::string{scope},
                                          base);
}

std::shared_ptr<cloud::TokenSource> FromJson(std::string_view json,
                                             std::string_view scope,
                                             const http::Proxy& proxy) {
  auto parsed = cloud::Json::Parse(json);
  if (!parsed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Google credentials are not a JSON object"));
  }
  const auto type = parsed->Text("type");
  if (type == "service_account") {
    http::Options base;
    base.proxy = proxy;
    return FromKey(
      {.email = std::string{parsed->Text("client_email")},
       .private_key = std::string{parsed->Text("private_key")},
       .private_key_id = std::string{parsed->Text("private_key_id")},
       .token_uri = std::string{parsed->Text("token_uri")}},
      scope, base);
  }
  if (type == "authorized_user") {
    const auto id = parsed->Text("client_id");
    const auto secret = parsed->Text("client_secret");
    const auto refresh = parsed->Text("refresh_token");
    if (id.empty() || secret.empty() || refresh.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Google authorized user credentials need "
                              "client_id, client_secret and refresh_token"));
    }
    return std::make_shared<AuthorizedUser>(
      std::string{id}, std::string{secret}, std::string{refresh},
      std::string{parsed->Text("token_uri")}, proxy);
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Google credentials of type '", type,
            "' are not supported; use a service account key or the "
            "application default credentials of a user"));
}

std::shared_ptr<cloud::TokenSource> FromFile(const std::string& path,
                                             std::string_view scope,
                                             const http::Proxy& proxy) {
  using Key = std::tuple<std::string, std::string, http::Proxy>;
  static absl::NoDestructor<absl::Mutex> mutex;
  static absl::NoDestructor<
    containers::NodeHashMap<Key, std::weak_ptr<cloud::TokenSource>>>
    sources;
  const Key key{scope, path, proxy};
  {
    absl::MutexLock lock{mutex.get()};
    if (auto source = (*sources)[key].lock()) {
      return source;
    }
  }
  auto content = cloud::ReadFile(path);
  if (!content) {
    const int error = errno;
    THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForFileAccess(error)),
                    ERR_MSG("Could not read Google credentials file '", path,
                            "': ", strerror(error)));
  }
  auto source = FromJson(*content, scope, proxy);
  absl::MutexLock lock{mutex.get()};
  auto& slot = (*sources)[key];
  if (auto existing = slot.lock()) {
    return existing;
  }
  slot = source;
  return source;
}

std::shared_ptr<cloud::TokenSource> Default(std::string_view scope,
                                            const http::Proxy& proxy) {
  auto file = cloud::Env("GOOGLE_APPLICATION_CREDENTIALS");
  if (file.empty()) {
    file = DefaultCredentialsFile();
    struct stat info;
    if (::stat(file.c_str(), &info) != 0) {
      file.clear();
    }
  }
  if (!file.empty()) {
    return FromFile(file, scope, proxy);
  }
  static absl::NoDestructor<absl::Mutex> mutex;
  static absl::NoDestructor<
    containers::FlatHashMap<std::string, std::shared_ptr<cloud::TokenSource>>>
    servers;
  absl::MutexLock lock{mutex.get()};
  auto it = servers->find(scope);
  if (it == servers->end()) {
    it = servers
           ->emplace(std::string{scope},
                     std::make_shared<Metadata>(std::string{scope}))
           .first;
  }
  return it->second;
}

std::string DefaultCredentialsFile() {
  auto config = cloud::Env("CLOUDSDK_CONFIG");
  if (!config.empty()) {
    return absl::StrCat(config, "/application_default_credentials.json");
  }
  return cloud::HomePath(".config/gcloud/application_default_credentials.json");
}

}  // namespace irs::gcp
