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

#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <gtest/gtest.h>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

#include <atomic>
#include <memory>
#include <string>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/json/object.hpp"
#include "server/remote/cloud/command.hpp"
#include "server/remote/cloud/gcp/credentials.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/utils/system/environment.hpp"
#include "tests/server/network/http/test_server.hpp"

namespace irs::gcp {
namespace {

using http::test::Ok;
using http::test::Reply;
using http::test::Server;
using tests::Directory;
using tests::Environment;

struct Key {
  Key() : key{EVP_RSA_gen(2048), &EVP_PKEY_free} {
    std::unique_ptr<BIO, decltype(&BIO_free)> bio{BIO_new(BIO_s_mem()),
                                                  &BIO_free};
    PEM_write_bio_PrivateKey(bio.get(), key.get(), nullptr, nullptr, 0, nullptr,
                             nullptr);
    char* data = nullptr;
    const auto size = BIO_get_mem_data(bio.get(), &data);
    pem.assign(data, static_cast<size_t>(size));
  }

  bool Verify(std::string_view message, std::string_view signature) const {
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context{
      EVP_MD_CTX_new(), &EVP_MD_CTX_free};
    return EVP_DigestVerifyInit(context.get(), nullptr, EVP_sha256(), nullptr,
                                key.get()) == 1 &&
           EVP_DigestVerify(
             context.get(),
             reinterpret_cast<const unsigned char*>(signature.data()),
             signature.size(),
             reinterpret_cast<const unsigned char*>(message.data()),
             message.size()) == 1;
  }

  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key;
  std::string pem;
};

std::string JsonEscape(std::string_view text) {
  return absl::StrReplaceAll(text, {{"\n", "\\n"}});
}

std::string Form(std::string_view body, std::string_view name) {
  for (const auto pair : absl::StrSplit(body, '&')) {
    const auto equals = pair.find('=');
    if (pair.substr(0, equals) == name) {
      return std::string{pair.substr(equals + 1)};
    }
  }
  return {};
}

std::shared_ptr<const cloud::Token> FreshDefault() {
  auto current = Default()->Current();
  return Default()->Refresh(current.get());
}

std::string Token(std::string_view value) {
  return Ok(absl::StrCat(R"({"access_token": ")", value,
                         R"(", "expires_in": 3599, "token_type": "Bearer"})"));
}

std::string Claim(std::string_view body, std::string_view name) {
  const std::vector<std::string> parts =
    absl::StrSplit(Form(body, "assertion"), '.');
  std::string claims;
  if (parts.size() != 3 || !absl::WebSafeBase64Unescape(parts[1], &claims)) {
    return {};
  }
  auto parsed = cloud::Json::Parse(claims);
  return parsed ? std::string{parsed->Text(name)} : std::string{};
}

std::string Execute(duckdb::Connection& connection, const std::string& sql) {
  auto result = connection.Query(sql);
  return result->HasError() ? result->GetError() : std::string{};
}

TEST(GcpCredentialsTest, SignsAServiceAccountAssertion) {
  Key key;
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string& body) {
    ++calls;
    EXPECT_TRUE(head.starts_with("POST /token ")) << head;
    EXPECT_TRUE(absl::StrContains(
      head, "Content-Type: application/x-www-form-urlencoded"));
    EXPECT_EQ(Form(body, "grant_type"),
              "urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer");
    const std::vector<std::string> parts =
      absl::StrSplit(Form(body, "assertion"), '.');
    EXPECT_EQ(parts.size(), 3);
    if (parts.size() != 3) {
      return Reply{"HTTP/1.1 400 Bad\r\nContent-Length: 0\r\n\r\n"};
    }
    std::string header;
    std::string claims;
    std::string signature;
    EXPECT_TRUE(absl::WebSafeBase64Unescape(parts[0], &header));
    EXPECT_TRUE(absl::WebSafeBase64Unescape(parts[1], &claims));
    EXPECT_TRUE(absl::WebSafeBase64Unescape(parts[2], &signature));
    EXPECT_TRUE(key.Verify(absl::StrCat(parts[0], ".", parts[1]), signature));
    auto parsed_header = cloud::Json::Parse(header);
    auto parsed = cloud::Json::Parse(claims);
    EXPECT_TRUE(parsed_header && parsed);
    if (parsed_header && parsed) {
      EXPECT_EQ(parsed_header->Text("alg"), "RS256");
      EXPECT_EQ(parsed_header->Text("kid"), "key\t1");
      EXPECT_EQ(parsed->Text("iss"), "robot@project.iam.gserviceaccount.com");
      EXPECT_EQ(parsed->Text("scope"), kScope);
      EXPECT_TRUE(absl::EndsWith(parsed->Text("aud"), "/token"));
      EXPECT_EQ(*parsed->Integer("exp") - *parsed->Integer("iat"), 3600);
    }
    return Reply{Token("ya29.service")};
  }};
  const auto json = absl::StrCat(
    R"({"type": "service_account", "project_id": "project",
        "private_key_id": "key\t1", "private_key": ")",
    JsonEscape(key.pem), R"(",
        "client_email": "robot@project.iam.gserviceaccount.com",
        "token_uri": ")",
    server.Url("/token"), R"("})");
  auto source = FromJson(json);
  auto token = source->Current();
  ASSERT_TRUE(token);
  EXPECT_EQ(token->value, "ya29.service");
  EXPECT_GT(token->expiration, cloud::UnixNow() + 3000);
  EXPECT_EQ(source->Current(), token);
  EXPECT_EQ(calls.load(), 1);

  Directory directory;
  const auto path = directory.Write("key.json", json);
  auto kept = FromFile(path);
  token = kept->Current();
  ASSERT_TRUE(token);
  directory.Write("key.json", "{}");
  EXPECT_EQ(kept->Refresh(token.get()), token);
  directory.Write("key.json", json);
  EXPECT_THROW(FromFile(directory.Path("missing.json")), duckdb::IOException);
  EXPECT_THROW(FromJson(R"({"type": "service_account"})"),
               duckdb::InvalidConfigurationException);
  EXPECT_THROW(FromJson(R"({"type": "external_account"})"),
               duckdb::NotImplementedException);
  EXPECT_THROW(FromJson("[]"), duckdb::InvalidConfigurationException);
  auto broken = FromJson(absl::StrCat(
    R"({"type": "service_account", "private_key": "nope",
        "client_email": "robot@project", "token_uri": ")",
    server.Url("/token"), R"("})"));
  EXPECT_THROW(broken->Current(), duckdb::InvalidConfigurationException);
}

TEST(GcpCredentialsTest, RefreshesUserCredentialsThroughTheDefaultChain) {
  Environment env;
  Directory directory;
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string& body) {
    ++calls;
    EXPECT_TRUE(head.starts_with("POST /token ")) << head;
    EXPECT_EQ(Form(body, "grant_type"), "refresh_token");
    EXPECT_EQ(Form(body, "client_id"), "client.apps");
    EXPECT_EQ(Form(body, "client_secret"), "shh");
    EXPECT_EQ(Form(body, "refresh_token"), "1%2Frefresh");
    if (calls == 1) {
      return Reply{Ok(R"({"error": "invalid_grant"})")};
    }
    return Reply{Token("ya29.user")};
  }};
  const auto json = absl::StrCat(R"({"type": "authorized_user",
        "client_id": "client.apps", "client_secret": "shh",
        "refresh_token": "1/refresh", "token_uri": ")",
                                 server.Url("/token"), R"("})");
  const auto path = directory.Write("adc.json", json);
  env.Set("GOOGLE_APPLICATION_CREDENTIALS", path);
  try {
    FromJson(json)->Current();
    FAIL();
  } catch (const duckdb::IOException& error) {
    EXPECT_TRUE(absl::StrContains(error.what(), "no access_token"))
      << error.what();
  }
  auto source = FromFile(path);
  auto token = source->Current();
  ASSERT_TRUE(token);
  EXPECT_EQ(token->value, "ya29.user");
  auto chained = FreshDefault();
  ASSERT_TRUE(chained);
  EXPECT_EQ(chained->value, "ya29.user");

  env.Unset("GOOGLE_APPLICATION_CREDENTIALS");
  env.Set("CLOUDSDK_CONFIG", directory.Path("gcloud"));
  EXPECT_EQ(DefaultCredentialsFile(),
            directory.Path("gcloud/application_default_credentials.json"));
}

TEST(GcpCredentialsTest, AsksTheMetadataServer) {
  Environment env;
  Directory directory;
  Server server{[&](const std::string& head, const std::string&) {
    EXPECT_TRUE(
      head.starts_with("GET /computeMetadata/v1/instance/service-accounts/"
                       "default/token "))
      << head;
    EXPECT_TRUE(absl::StrContains(head, "\r\nMetadata-Flavor: Google\r\n"));
    return Reply{Token("ya29.metadata")};
  }};
  env.Unset("GOOGLE_APPLICATION_CREDENTIALS");
  env.Set("CLOUDSDK_CONFIG", directory.Path("none"));
  env.Set("GCE_METADATA_HOST", server.Url("").substr(7));
  auto token = FreshDefault();
  ASSERT_TRUE(token);
  EXPECT_EQ(token->value, "ya29.metadata");
}

TEST(GcpCredentialsTest, SendsTokenRequestsThroughTheProxyAndMetadataDirectly) {
  Environment env;
  Directory directory;
  Key key;
  std::atomic<int> proxied = 0;
  Server proxy{[&](const std::string& head, const std::string&) {
    ++proxied;
    EXPECT_TRUE(head.starts_with("POST http://oauth2.invalid/token ")) << head;
    return Reply{Token("ya29.proxied")};
  }};
  Server metadata{[&](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.starts_with("GET /computeMetadata/v1/")) << head;
    return Reply{Token("ya29.local")};
  }};
  const http::Proxy through{.host = "127.0.0.1", .port = proxy.Port()};
  const auto user = directory.Write(
    "user.json", R"({"type": "authorized_user", "client_id": "c",
        "client_secret": "s", "refresh_token": "r",
        "token_uri": "http://oauth2.invalid/token"})");
  EXPECT_EQ(FromFile(user, kScope, through)->Current()->value, "ya29.proxied");
  const auto robot = absl::StrCat(
    R"({"type": "service_account", "private_key": ")", JsonEscape(key.pem),
    R"(", "client_email": "robot@project.iam.gserviceaccount.com",
        "token_uri": "http://oauth2.invalid/token"})");
  EXPECT_EQ(FromJson(robot, kScope, through)->Current()->value, "ya29.proxied");
  env.Unset("GOOGLE_APPLICATION_CREDENTIALS");
  env.Set("CLOUDSDK_CONFIG", directory.Path("none"));
  env.Set("GCE_METADATA_HOST", metadata.Url("").substr(7));
  EXPECT_EQ(Default("https://www.googleapis.com/auth/proxy.test", through)
              ->Current()
              ->value,
            "ya29.local");
  EXPECT_EQ(proxied.load(), 2);
  EXPECT_EQ(metadata.Requests(), 1);
}

TEST(GcpCredentialsTest, AuthorizesIcebergCatalogs) {
  constexpr std::string_view kScopes =
    "https://www.googleapis.com/auth/bigquery,"
    "https://www.googleapis.com/auth/devstorage.read_only";
  Environment env;
  Directory directory;
  Key key;
  std::atomic<int> tokens = 0;
  std::atomic<int> configs = 0;
  Server server{[&](const std::string& head, const std::string& body) {
    if (head.starts_with("POST /token ")) {
      EXPECT_EQ(Claim(body, "iss"), "robot@project.iam.gserviceaccount.com");
      EXPECT_EQ(Claim(body, "scope"),
                absl::StrReplaceAll(kScopes, {{",", " "}}));
      return Reply{Token(absl::StrCat("ya29.", ++tokens))};
    }
    if (head.starts_with("GET /computeMetadata/")) {
      EXPECT_TRUE(absl::StrContains(
        head,
        "/token?scopes=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fbigquery%2C"
        "https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fdevstorage.read_only "))
        << head;
      return Reply{Token("ya29.metadata")};
    }
    EXPECT_TRUE(head.starts_with("GET /v1/config?warehouse=warehouse "))
      << head;
    EXPECT_TRUE(absl::StrContains(head, "\r\nx-goog-user-project: project\r\n"))
      << head;
    if (++configs == 1) {
      EXPECT_TRUE(
        absl::StrContains(head, "\r\nAuthorization: Bearer ya29.2\r\n"))
        << head;
      return Reply{"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n"};
    }
    EXPECT_TRUE(absl::StrContains(head, "\r\nAuthorization: Bearer ya29.3\r\n"))
      << head;
    return Reply{Ok(R"({"defaults": {}, "overrides": {}})")};
  }};
  auto connection = std::make_unique<duckdb::Connection>();
  EXPECT_EQ(
    Execute(
      *connection,
      absl::StrCat(
        "CREATE SECRET gcp_iceberg_key (TYPE ICEBERG, PROVIDER google, "
        "CLIENT_EMAIL 'robot@project.iam.gserviceaccount.com', PRIVATE_KEY '",
        key.pem, "', TOKEN_URI '", server.Url("/token"), "', OAUTH2_SCOPE '",
        kScopes,
        "', EXTRA_HTTP_HEADERS MAP {'x-goog-user-project': 'project'})")),
    "");
  EXPECT_EQ(tokens.load(), 1);
  EXPECT_EQ(
    Execute(*connection,
            absl::StrCat("ATTACH 'warehouse' AS gcp_iceberg (TYPE ICEBERG, "
                         "URI '",
                         server.Url(""),
                         "', SECRET 'gcp_iceberg_key', "
                         "ACCESS_DELEGATION_MODE 'none')")),
    "");
  EXPECT_EQ(tokens.load(), 3);
  EXPECT_EQ(configs.load(), 2);
  EXPECT_EQ(Execute(*connection, "DETACH gcp_iceberg"), "");
  EXPECT_EQ(Execute(*connection, "DROP SECRET gcp_iceberg_key"), "");

  EXPECT_TRUE(absl::StrContains(
    Execute(*connection,
            "CREATE SECRET gcp_iceberg_half (TYPE ICEBERG, PROVIDER google, "
            "CLIENT_EMAIL 'robot@project.iam.gserviceaccount.com')"),
    "require both 'client_email' and 'private_key'"));
  EXPECT_TRUE(absl::StrContains(
    Execute(
      *connection,
      absl::StrCat("CREATE SECRET gcp_iceberg_uri (TYPE ICEBERG, PROVIDER "
                   "google, TOKEN_URI '",
                   server.Url("/token"), "')")),
    "'token_uri' belongs to a service account key"));

  env.Unset("GOOGLE_APPLICATION_CREDENTIALS");
  env.Set("CLOUDSDK_CONFIG", directory.Path("none"));
  env.Set("GCE_METADATA_HOST", server.Url("").substr(7));
  EXPECT_EQ(Execute(*connection,
                    absl::StrCat("CREATE SECRET gcp_iceberg_vm (TYPE ICEBERG, "
                                 "PROVIDER google, OAUTH2_SCOPE '",
                                 kScopes, "')")),
            "");
  EXPECT_EQ(Execute(*connection, "DROP SECRET gcp_iceberg_vm"), "");
  env.Set("GCE_METADATA_HOST", "127.0.0.1:1");
  EXPECT_TRUE(absl::StrContains(
    Execute(*connection,
            "CREATE SECRET gcp_iceberg_none (TYPE ICEBERG, PROVIDER google, "
            "OAUTH2_SCOPE "
            "'https://www.googleapis.com/auth/cloud-platform.read-only')"),
    "No Google credentials found"));
}

}  // namespace
}  // namespace irs::gcp
