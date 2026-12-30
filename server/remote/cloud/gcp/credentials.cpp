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

#include "server/remote/cloud/gcp/credentials.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <sys/stat.h>

#include <cerrno>
#include <cstring>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/object.hpp"
#include "iresearch/utils/string/url.hpp"
#include "iresearch/utils/system/whole_file.hpp"
#include "server/remote/cloud/command.hpp"

namespace irs::gcp {
namespace {

constexpr int64_t kAssertionLifetime = 3600;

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
      absl::StrAppend(
        &header, R"(,"kid":)",
        duckdb::JSONStringWriter::EscapedString(_key.private_key_id));
    }
    header += '}';
    const auto claims = absl::StrCat(
      R"({"iss":)", duckdb::JSONStringWriter::EscapedString(_key.email),
      R"(,"scope":)", duckdb::JSONStringWriter::EscapedString(_scope),
      R"(,"aud":)", duckdb::JSONStringWriter::EscapedString(_key.token_uri),
      R"(,"iat":)", now, R"(,"exp":)", now + kAssertionLifetime, "}");
    std::string body;
    url::AppendParameter(body, "grant_type",
                         "urn:ietf:params:oauth:grant-type:jwt-bearer");
    url::AppendParameter(body, "assertion",
                         cloud::SignedJwt(header, claims, _key.private_key));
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
    std::string body;
    url::AppendParameter(body, "grant_type", "refresh_token");
    url::AppendParameter(body, "client_id", _client_id);
    url::AppendParameter(body, "client_secret", _client_secret);
    url::AppendParameter(body, "refresh_token", _refresh_token);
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

//! The key may be replaced while the server runs, so the file is read for every
//! token
class KeyFile final : public cloud::TokenSource {
 public:
  KeyFile(std::string path, std::string scope, http::Proxy proxy)
    : _path{std::move(path)},
      _scope{std::move(scope)},
      _proxy{std::move(proxy)} {}

  std::shared_ptr<cloud::TokenSource> Read() const {
    auto content = ReadFile(_path);
    if (!content) {
      THROW_SQL_ERROR(ERR_CODE(pg::ErrcodeForFileAccess(errno)),
                      ERR_MSG("Could not read Google credentials file '", _path,
                              "': ", strerror(errno)));
    }
    return FromJson(*content, _scope, _proxy);
  }

 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto token = Read()->Current();
    return token ? std::optional{*token} : std::nullopt;
  }

 private:
  std::string _path;
  std::string _scope;
  http::Proxy _proxy;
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
      url += "?scopes=";
      url::AppendEncoded(url, absl::StrReplaceAll(_scope, {{" ", ","}}));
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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Google credentials of type '", type,
                          "' are not supported; use a service account key or "
                          "the application default credentials of a user"));
}

std::shared_ptr<cloud::TokenSource> FromFile(const std::string& path,
                                             std::string_view scope,
                                             const http::Proxy& proxy) {
  auto source = std::make_shared<KeyFile>(path, std::string{scope}, proxy);
  source->Read();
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
  return std::make_shared<Metadata>(std::string{scope});
}

std::string DefaultCredentialsFile() {
  auto config = cloud::Env("CLOUDSDK_CONFIG");
  if (!config.empty()) {
    return absl::StrCat(config, "/application_default_credentials.json");
  }
  return cloud::HomePath(".config/gcloud/application_default_credentials.json");
}

}  // namespace irs::gcp
