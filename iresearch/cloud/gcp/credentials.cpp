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
#include <absl/synchronization/mutex.h>
#include <sys/stat.h>

#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/json.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>

namespace irs::gcp {
namespace {

constexpr std::string_view kTokenUri = "https://oauth2.googleapis.com/token";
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
  ServiceAccount(std::string email, std::string key, std::string key_id,
                 std::string token_uri)
    : _email{std::move(email)},
      _key{std::move(key)},
      _key_id{std::move(key_id)},
      _token_uri{token_uri.empty() ? std::string{kTokenUri}
                                   : std::move(token_uri)} {}

 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto now = cloud::UnixNow();
    std::string header = R"({"alg":"RS256","typ":"JWT")";
    if (!_key_id.empty()) {
      header += R"(,"kid":)";
      AppendJsonString(header, _key_id);
    }
    header += '}';
    std::string claims = R"({"iss":)";
    AppendJsonString(claims, _email);
    claims += R"(,"scope":)";
    AppendJsonString(claims, kScope);
    claims += R"(,"aud":)";
    AppendJsonString(claims, _token_uri);
    absl::StrAppend(&claims, R"(,"iat":)", now, R"(,"exp":)",
                    now + kAssertionLifetime, "}");
    auto assertion =
      absl::StrCat(cloud::Base64Url(header), ".", cloud::Base64Url(claims));
    const auto signature = cloud::SignRs256(_key, assertion);
    absl::StrAppend(&assertion, ".", cloud::Base64Url(signature));
    const auto body = absl::StrCat(
      "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&"
      "assertion=",
      assertion);
    return cloud::ParseToken(
      cloud::Post(Defaults(), _token_uri, "application/x-www-form-urlencoded",
                  body, {}),
      absl::StrCat("the Google token endpoint for ", _email), "access_token");
  }

 private:
  std::string _email;
  std::string _key;
  std::string _key_id;
  std::string _token_uri;
};

class AuthorizedUser final : public cloud::TokenSource {
 public:
  AuthorizedUser(std::string client_id, std::string client_secret,
                 std::string refresh_token, std::string token_uri)
    : _client_id{std::move(client_id)},
      _client_secret{std::move(client_secret)},
      _refresh_token{std::move(refresh_token)},
      _token_uri{token_uri.empty() ? std::string{kTokenUri}
                                   : std::move(token_uri)} {}

 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto body = absl::StrCat(
      "grant_type=refresh_token&client_id=", cloud::FormEncode(_client_id),
      "&client_secret=", cloud::FormEncode(_client_secret),
      "&refresh_token=", cloud::FormEncode(_refresh_token));
    return cloud::ParseToken(
      cloud::Post(Defaults(), _token_uri, "application/x-www-form-urlencoded",
                  body, {}),
      "the Google token endpoint for the application default credentials",
      "access_token");
  }

 private:
  std::string _client_id;
  std::string _client_secret;
  std::string _refresh_token;
  std::string _token_uri;
};

class Metadata final : public cloud::TokenSource {
 protected:
  std::optional<cloud::Token> Fetch() final {
    auto host = cloud::Env("GCE_METADATA_HOST");
    if (host.empty()) {
      host = "metadata.google.internal";
    }
    const auto url = absl::StrCat(
      "http://", host,
      "/computeMetadata/v1/instance/service-accounts/default/token");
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
};

class Chain final : public cloud::TokenSource {
 protected:
  std::optional<cloud::Token> Fetch() final {
    auto file = cloud::Env("GOOGLE_APPLICATION_CREDENTIALS");
    if (file.empty()) {
      file = DefaultCredentialsFile();
      struct stat info;
      if (::stat(file.c_str(), &info) != 0) {
        file.clear();
      }
    }
    auto source = file.empty() ? Shared("") : FromFile(file);
    auto token = source->Current();
    if (!token) {
      return std::nullopt;
    }
    return *token;
  }

 private:
  static std::shared_ptr<cloud::TokenSource> Shared(const std::string&) {
    static absl::NoDestructor<std::shared_ptr<cloud::TokenSource>> metadata{
      std::make_shared<Metadata>()};
    return *metadata;
  }
};

}  // namespace

std::shared_ptr<cloud::TokenSource> FromJson(std::string_view json) {
  auto parsed = cloud::Json::Parse(json);
  if (!parsed) {
    throw duckdb::InvalidConfigurationException(
      "Google credentials are not a JSON object");
  }
  const auto type = parsed->Text("type");
  if (type == "service_account") {
    const auto email = parsed->Text("client_email");
    const auto key = parsed->Text("private_key");
    if (email.empty() || key.empty()) {
      throw duckdb::InvalidConfigurationException(
        "Google service account credentials need client_email and "
        "private_key");
    }
    return std::make_shared<ServiceAccount>(
      std::string{email}, std::string{key},
      std::string{parsed->Text("private_key_id")},
      std::string{parsed->Text("token_uri")});
  }
  if (type == "authorized_user") {
    const auto id = parsed->Text("client_id");
    const auto secret = parsed->Text("client_secret");
    const auto refresh = parsed->Text("refresh_token");
    if (id.empty() || secret.empty() || refresh.empty()) {
      throw duckdb::InvalidConfigurationException(
        "Google authorized user credentials need client_id, client_secret and "
        "refresh_token");
    }
    return std::make_shared<AuthorizedUser>(
      std::string{id}, std::string{secret}, std::string{refresh},
      std::string{parsed->Text("token_uri")});
  }
  throw duckdb::NotImplementedException(
    "Google credentials of type '%s' are not supported; use a service account "
    "key or the application default credentials of a user",
    std::string{type});
}

std::shared_ptr<cloud::TokenSource> FromFile(const std::string& path) {
  static absl::NoDestructor<absl::Mutex> mutex;
  static absl::NoDestructor<
    containers::FlatHashMap<std::string, std::weak_ptr<cloud::TokenSource>>>
    sources;
  {
    absl::MutexLock lock{mutex.get()};
    if (auto source = (*sources)[path].lock()) {
      return source;
    }
  }
  auto content = cloud::ReadFile(path);
  if (!content) {
    throw duckdb::IOException("Could not read Google credentials file '%s'",
                              path);
  }
  auto source = FromJson(*content);
  absl::MutexLock lock{mutex.get()};
  auto& slot = (*sources)[path];
  if (auto existing = slot.lock()) {
    return existing;
  }
  slot = source;
  return source;
}

std::shared_ptr<cloud::TokenSource> Default() {
  static absl::NoDestructor<std::shared_ptr<cloud::TokenSource>> chain{
    std::make_shared<Chain>()};
  return *chain;
}

std::string DefaultCredentialsFile() {
  auto config = cloud::Env("CLOUDSDK_CONFIG");
  if (!config.empty()) {
    return absl::StrCat(config, "/application_default_credentials.json");
  }
  return cloud::HomePath(".config/gcloud/application_default_credentials.json");
}

}  // namespace irs::gcp
