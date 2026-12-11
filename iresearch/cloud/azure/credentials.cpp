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

#include "iresearch/cloud/azure/credentials.hpp"

#include <absl/base/no_destructor.h>
#include <absl/random/random.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/synchronization/mutex.h>
#include <openssl/bio.h>
#include <openssl/pem.h>
#include <openssl/pkcs12.h>
#include <openssl/sha.h>
#include <openssl/x509.h>

#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/json.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <vector>

namespace irs::azure {
namespace {

constexpr std::string_view kResource = "https://storage.azure.com";
constexpr std::string_view kAssertionType =
  "urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer";

[[noreturn]] void Unavailable(std::string_view source, std::string_view why) {
  throw duckdb::IOException("%s is unavailable: %s", std::string{source},
                            std::string{why});
}

http::Options Defaults() { return cloud::TokenOptions(http::Options{}); }

std::string TokenUrl(std::string_view tenant) {
  auto authority = cloud::Env("AZURE_AUTHORITY_HOST");
  if (authority.empty()) {
    authority = "https://login.microsoftonline.com";
  }
  while (!authority.empty() && authority.back() == '/') {
    authority.pop_back();
  }
  return absl::StrCat(authority, "/", tenant, "/oauth2/v2.0/token");
}

cloud::Token Exchange(std::string_view tenant, std::string_view client,
                      std::string_view credential, std::string_view source) {
  const auto body = absl::StrCat(
    "grant_type=client_credentials&client_id=", cloud::FormEncode(client),
    "&scope=", cloud::FormEncode(kStorageScope), credential);
  return cloud::ParseToken(
    cloud::Post(Defaults(), TokenUrl(tenant),
                "application/x-www-form-urlencoded", body, {}),
    source, "access_token");
}

std::shared_ptr<cloud::TokenSource> Shared(
  const std::string& key,
  std::shared_ptr<cloud::TokenSource> (*make)(const std::string&)) {
  static absl::NoDestructor<absl::Mutex> mutex;
  static absl::NoDestructor<
    containers::FlatHashMap<std::string, std::weak_ptr<cloud::TokenSource>>>
    sources;
  {
    absl::MutexLock lock{mutex.get()};
    if (auto source = (*sources)[key].lock()) {
      return source;
    }
  }
  auto source = make(key);
  absl::MutexLock lock{mutex.get()};
  auto& slot = (*sources)[key];
  if (auto existing = slot.lock()) {
    return existing;
  }
  slot = source;
  return source;
}

std::vector<std::string_view> Fields(std::string_view key) {
  return absl::StrSplit(key, '\n');
}

class Secret final : public cloud::TokenSource {
 public:
  Secret(std::string tenant, std::string client, std::string secret)
    : _tenant{std::move(tenant)},
      _client{std::move(client)},
      _secret{std::move(secret)} {}

 protected:
  std::optional<cloud::Token> Fetch() final {
    return Exchange(_tenant, _client,
                    absl::StrCat("&client_secret=", cloud::FormEncode(_secret)),
                    absl::StrCat("Microsoft Entra ID for client ", _client));
  }

 private:
  std::string _tenant;
  std::string _client;
  std::string _secret;
};

class Certificate final : public cloud::TokenSource {
 public:
  Certificate(std::string tenant, std::string client, const std::string& path)
    : _tenant{std::move(tenant)}, _client{std::move(client)} {
    auto content = cloud::ReadFile(path);
    if (!content) {
      throw duckdb::IOException("Could not read the client certificate '%s'",
                                path);
    }
    std::unique_ptr<BIO, decltype(&BIO_free)> bio{
      BIO_new_mem_buf(content->data(), static_cast<int>(content->size())),
      &BIO_free};
    std::unique_ptr<X509, decltype(&X509_free)> certificate{nullptr,
                                                            &X509_free};
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key{nullptr,
                                                            &EVP_PKEY_free};
    if (absl::StrContains(*content, "-----BEGIN")) {
      certificate.reset(
        PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr));
      _key = *content;
    } else {
      std::unique_ptr<PKCS12, decltype(&PKCS12_free)> bundle{
        d2i_PKCS12_bio(bio.get(), nullptr), &PKCS12_free};
      EVP_PKEY* parsed_key = nullptr;
      X509* parsed_certificate = nullptr;
      if (bundle && PKCS12_parse(bundle.get(), "", &parsed_key,
                                 &parsed_certificate, nullptr) == 1) {
        key.reset(parsed_key);
        certificate.reset(parsed_certificate);
        std::unique_ptr<BIO, decltype(&BIO_free)> out{BIO_new(BIO_s_mem()),
                                                      &BIO_free};
        PEM_write_bio_PrivateKey(out.get(), key.get(), nullptr, nullptr, 0,
                                 nullptr, nullptr);
        char* data = nullptr;
        const auto size = BIO_get_mem_data(out.get(), &data);
        _key.assign(data, static_cast<size_t>(size));
      }
    }
    if (!certificate || _key.empty()) {
      throw duckdb::InvalidConfigurationException(
        "The client certificate '%s' needs a certificate and its private key "
        "in PEM or an unencrypted PKCS#12 file",
        path);
    }
    const auto size = i2d_X509(certificate.get(), nullptr);
    std::string der(static_cast<size_t>(size), '\0');
    auto* out = reinterpret_cast<unsigned char*>(der.data());
    i2d_X509(certificate.get(), &out);
    unsigned char digest[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(der.data()), der.size(),
         digest);
    _thumbprint =
      cloud::Base64Url({reinterpret_cast<const char*>(digest), sizeof(digest)});
  }

 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto now = cloud::UnixNow();
    const auto url = TokenUrl(_tenant);
    absl::BitGen random;
    const auto id =
      absl::StrFormat("%016x%016x", absl::Uniform<uint64_t>(random),
                      absl::Uniform<uint64_t>(random));
    const auto header = absl::StrCat(R"({"alg":"RS256","typ":"JWT","x5t":")",
                                     _thumbprint, R"("})");
    const auto claims = absl::StrCat(
      R"({"aud":")", url, R"(","iss":")", _client, R"(","sub":")", _client,
      R"(","jti":")", id, R"(","nbf":)", now, R"(,"exp":)", now + 600, "}");
    auto assertion =
      absl::StrCat(cloud::Base64Url(header), ".", cloud::Base64Url(claims));
    absl::StrAppend(&assertion, ".",
                    cloud::Base64Url(cloud::SignRs256(_key, assertion)));
    return Exchange(_tenant, _client,
                    absl::StrCat("&client_assertion_type=", kAssertionType,
                                 "&client_assertion=", assertion),
                    absl::StrCat("Microsoft Entra ID for client ", _client));
  }

 private:
  std::string _tenant;
  std::string _client;
  std::string _key;
  std::string _thumbprint;
};

class Workload final : public cloud::TokenSource {
 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto tenant = cloud::Env("AZURE_TENANT_ID");
    const auto client = cloud::Env("AZURE_CLIENT_ID");
    const auto file = cloud::Env("AZURE_FEDERATED_TOKEN_FILE");
    if (tenant.empty() || client.empty() || file.empty()) {
      Unavailable("Workload identity",
                  "AZURE_TENANT_ID, AZURE_CLIENT_ID and "
                  "AZURE_FEDERATED_TOKEN_FILE must be set");
    }
    auto assertion = cloud::ReadFile(file);
    if (!assertion) {
      Unavailable("Workload identity",
                  absl::StrCat("cannot read the token file '", file, "'"));
    }
    return Exchange(
      tenant, client,
      absl::StrCat("&client_assertion_type=", kAssertionType,
                   "&client_assertion=",
                   cloud::FormEncode(absl::StripAsciiWhitespace(*assertion))),
      "Microsoft Entra ID for the workload identity");
  }
};

class ManagedSource final : public cloud::TokenSource {
 public:
  explicit ManagedSource(Identity identity) : _identity{std::move(identity)} {}

 protected:
  std::optional<cloud::Token> Fetch() final {
    auto options = Defaults();
    const auto endpoint = cloud::Env("IDENTITY_ENDPOINT");
    const auto header = cloud::Env("IDENTITY_HEADER");
    const auto msi = cloud::Env("MSI_ENDPOINT");
    std::string url;
    std::vector<http::Header> headers;
    std::string body;
    if (!endpoint.empty() && !header.empty()) {
      url = absl::StrCat(endpoint, "?api-version=2019-08-01&resource=",
                         cloud::FormEncode(kResource),
                         Select("client_id", "principal_id", "mi_res_id"));
      headers.push_back({"X-IDENTITY-HEADER", header});
    } else if (!endpoint.empty() && !cloud::Env("IMDS_ENDPOINT").empty()) {
      Unavailable("Managed identity",
                  "Azure Arc managed identities are not supported");
    } else if (!msi.empty() && !cloud::Env("MSI_SECRET").empty()) {
      url = absl::StrCat(
        msi, "?api-version=2017-09-01&resource=", cloud::FormEncode(kResource),
        Select("clientid", "principal_id", "mi_res_id"));
      headers.push_back({"secret", cloud::Env("MSI_SECRET")});
    } else if (!msi.empty()) {
      url = msi;
      body = absl::StrCat("resource=", cloud::FormEncode(kResource));
      headers.push_back({"Metadata", "true"});
    } else {
      auto host = cloud::Env("AZURE_POD_IDENTITY_AUTHORITY_HOST");
      if (host.empty()) {
        host = "http://169.254.169.254";
      }
      while (!host.empty() && host.back() == '/') {
        host.pop_back();
      }
      url =
        absl::StrCat(host,
                     "/metadata/identity/oauth2/token?api-version=2018-02-01"
                     "&resource=",
                     cloud::FormEncode(kResource),
                     Select("client_id", "object_id", "msi_res_id"));
      headers.push_back({"Metadata", "true"});
      options.connect_timeout = std::chrono::seconds{1};
      options.retries = 1;
    }
    auto response =
      body.empty()
        ? cloud::Get(options, url, headers)
        : cloud::Post(options, url, "application/x-www-form-urlencoded", body,
                      headers);
    if (response.status == 0) {
      Unavailable(
        "Managed identity",
        absl::StrCat("the endpoint did not answer: ", response.error));
    }
    return cloud::ParseToken(response, "the managed identity endpoint",
                             "access_token");
  }

 private:
  std::string Select(std::string_view client, std::string_view object,
                     std::string_view resource) const {
    if (!_identity.client_id.empty()) {
      return absl::StrCat("&", client, "=",
                          cloud::FormEncode(_identity.client_id));
    }
    if (!_identity.object_id.empty()) {
      return absl::StrCat("&", object, "=",
                          cloud::FormEncode(_identity.object_id));
    }
    if (!_identity.resource_id.empty()) {
      return absl::StrCat("&", resource, "=",
                          cloud::FormEncode(_identity.resource_id));
    }
    return {};
  }

  Identity _identity;
};

class Cli final : public cloud::TokenSource {
 protected:
  std::optional<cloud::Token> Fetch() final {
    auto command =
      absl::StrCat("az account get-access-token --output json --scope \"",
                   kStorageScope, "\"");
    auto result = cloud::RunCommand(command, std::chrono::seconds{13});
    if (result.status != 0) {
      Unavailable("Azure CLI", absl::StripAsciiWhitespace(
                                 result.err.empty() ? result.out : result.err));
    }
    auto json = cloud::Json::Parse(result.out);
    if (!json || json->Text("accessToken").empty()) {
      Unavailable("Azure CLI", "az printed no access token");
    }
    cloud::Token token{.value = std::string{json->Text("accessToken")}};
    if (auto until = json->Integer("expires_on")) {
      token.expiration = *until;
    } else if (auto parsed = cloud::ParseTime(json->Text("expiresOn"))) {
      token.expiration = *parsed;
    } else {
      token.expiration = cloud::UnixNow() + 300;
    }
    return token;
  }
};

class Environment final : public cloud::TokenSource {
 protected:
  std::optional<cloud::Token> Fetch() final {
    const auto tenant = cloud::Env("AZURE_TENANT_ID");
    const auto client = cloud::Env("AZURE_CLIENT_ID");
    const auto secret = cloud::Env("AZURE_CLIENT_SECRET");
    const auto certificate = cloud::Env("AZURE_CLIENT_CERTIFICATE_PATH");
    std::shared_ptr<cloud::TokenSource> source;
    if (!tenant.empty() && !client.empty() && !secret.empty()) {
      source = ClientSecret(tenant, client, secret);
    } else if (!tenant.empty() && !client.empty() && !certificate.empty()) {
      source = ClientCertificate(tenant, client, certificate);
    } else {
      Unavailable("Environment credential",
                  "AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET or "
                  "AZURE_CLIENT_CERTIFICATE_PATH must be set");
    }
    auto token = source->Current();
    if (!token) {
      return std::nullopt;
    }
    return *token;
  }
};

class Chained final : public cloud::TokenSource {
 public:
  Chained(
    std::string name,
    std::vector<std::pair<std::string, std::shared_ptr<cloud::TokenSource>>>
      sources)
    : _name{std::move(name)}, _sources{std::move(sources)} {}

 protected:
  std::optional<cloud::Token> Fetch() final {
    std::vector<std::string> errors;
    for (const auto& [name, source] : _sources) {
      try {
        if (auto token = source->Current()) {
          return *token;
        }
        errors.push_back(absl::StrCat(name, ": no token"));
      } catch (const std::exception& ex) {
        errors.push_back(
          absl::StrCat(name, ": ", duckdb::ErrorData{ex}.RawMessage()));
      }
    }
    throw duckdb::IOException(
      "No Azure credential of the chain '%s' provided a token: %s", _name,
      absl::StrJoin(errors, "; "));
  }

 private:
  std::string _name;
  std::vector<std::pair<std::string, std::shared_ptr<cloud::TokenSource>>>
    _sources;
};

std::shared_ptr<cloud::TokenSource> Item(std::string_view item) {
  if (item == "cli") {
    return Shared("cli", [](const std::string&) {
      return std::shared_ptr<cloud::TokenSource>{std::make_shared<Cli>()};
    });
  }
  if (item == "workload_identity") {
    return Shared("workload", [](const std::string&) {
      return std::shared_ptr<cloud::TokenSource>{std::make_shared<Workload>()};
    });
  }
  if (item == "managed_identity") {
    return azure::Managed({});
  }
  if (item == "env") {
    return Shared("env", [](const std::string&) {
      return std::shared_ptr<cloud::TokenSource>{
        std::make_shared<Environment>()};
    });
  }
  if (item == "default") {
    return Chain("env;workload_identity;managed_identity;cli");
  }
  throw duckdb::InvalidInputException("Unknown credential provider found: %s",
                                      std::string{item});
}

}  // namespace

std::shared_ptr<cloud::TokenSource> ClientSecret(std::string_view tenant,
                                                 std::string_view client,
                                                 std::string_view secret) {
  return Shared(
    absl::StrCat("secret\n", tenant, "\n", client, "\n", secret),
    [](const std::string& key) {
      const auto fields = Fields(key);
      return std::shared_ptr<cloud::TokenSource>{
        std::make_shared<Secret>(std::string{fields[1]}, std::string{fields[2]},
                                 std::string{fields[3]})};
    });
}

std::shared_ptr<cloud::TokenSource> ClientCertificate(std::string_view tenant,
                                                      std::string_view client,
                                                      std::string_view path) {
  return Shared(
    absl::StrCat("certificate\n", tenant, "\n", client, "\n", path),
    [](const std::string& key) {
      const auto fields = Fields(key);
      return std::shared_ptr<cloud::TokenSource>{std::make_shared<Certificate>(
        std::string{fields[1]}, std::string{fields[2]},
        std::string{fields[3]})};
    });
}

std::shared_ptr<cloud::TokenSource> Managed(const Identity& identity) {
  return Shared(absl::StrCat("managed\n", identity.client_id, "\n",
                             identity.object_id, "\n", identity.resource_id),
                [](const std::string& key) {
                  const auto fields = Fields(key);
                  return std::shared_ptr<cloud::TokenSource>{
                    std::make_shared<ManagedSource>(
                      Identity{std::string{fields[1]}, std::string{fields[2]},
                               std::string{fields[3]}})};
                });
}

std::shared_ptr<cloud::TokenSource> Chain(std::string_view chain) {
  std::vector<std::string> items;
  for (const auto item : absl::StrSplit(chain, ';', absl::SkipWhitespace{})) {
    items.emplace_back(absl::StripAsciiWhitespace(item));
    Item(items.back());
  }
  if (items.empty()) {
    throw duckdb::InvalidInputException(
      "The Azure credential chain '%s' names no provider", std::string{chain});
  }
  return Shared(
    absl::StrCat("chain\n", absl::StrJoin(items, ";")),
    [](const std::string& key) {
      const std::string_view chain = std::string_view{key}.substr(6);
      std::vector<std::pair<std::string, std::shared_ptr<cloud::TokenSource>>>
        sources;
      for (const auto item : absl::StrSplit(chain, ';')) {
        sources.emplace_back(std::string{item}, Item(item));
      }
      return std::shared_ptr<cloud::TokenSource>{
        std::make_shared<Chained>(std::string{chain}, std::move(sources))};
    });
}

}  // namespace irs::azure
