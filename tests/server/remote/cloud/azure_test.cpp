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
#include <absl/strings/str_split.h>
#include <gtest/gtest.h>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/sha.h>
#include <openssl/x509.h>
#include <sys/stat.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/json/object.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/remote/cloud/azure/credentials.hpp"
#include "server/remote/files/azure/config.hpp"
#include "server/remote/files/azure/store.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/system/environment.hpp"
#include "tests/server/network/http/test_server.hpp"

namespace irs::azure {
namespace {

using http::test::Ok;
using http::test::Reply;
using http::test::Server;
using tests::Directory;
using tests::Environment;

constexpr const char* kVariables[] = {
  "AZURE_AUTHORITY_HOST",
  "AZURE_TENANT_ID",
  "AZURE_CLIENT_ID",
  "AZURE_CLIENT_SECRET",
  "AZURE_CLIENT_CERTIFICATE_PATH",
  "AZURE_FEDERATED_TOKEN_FILE",
  "IDENTITY_ENDPOINT",
  "IDENTITY_HEADER",
  "IMDS_ENDPOINT",
  "MSI_ENDPOINT",
  "MSI_SECRET",
  "AZURE_POD_IDENTITY_AUTHORITY_HOST",
};

class AzureCredentialsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    for (const auto* name : kVariables) {
      env.Unset(name);
    }
  }

  Environment env;
  Directory directory;
};

std::string Form(std::string_view text, std::string_view name) {
  for (const auto pair : absl::StrSplit(text, absl::ByAnyChar("&? "))) {
    const auto equals = pair.find('=');
    if (equals != std::string_view::npos && pair.substr(0, equals) == name) {
      return std::string{pair.substr(equals + 1)};
    }
  }
  return {};
}

std::string Header(std::string_view head, std::string_view name) {
  const auto key = absl::StrCat("\r\n", name, ": ");
  const auto at = head.find(key);
  if (at == std::string_view::npos) {
    return {};
  }
  const auto begin = at + key.size();
  return std::string{head.substr(begin, head.find("\r\n", begin) - begin)};
}

std::string Token(std::string_view value) {
  return Ok(absl::StrCat(R"({"token_type": "Bearer", "access_token": ")", value,
                         R"(", "expires_in": 3599})"));
}

std::string Value(const std::shared_ptr<cloud::TokenSource>& source) {
  auto token = source->Current();
  return token ? token->value : std::string{};
}

TEST_F(AzureCredentialsTest, ExchangesClientSecretsAndFederatedTokens) {
  std::mutex mutex;
  std::vector<std::string> bodies;
  Server server{[&](const std::string& head, const std::string& body) {
    EXPECT_TRUE(head.starts_with("POST /tenant-1/oauth2/v2.0/token ")) << head;
    std::lock_guard lock{mutex};
    bodies.push_back(body);
    return Reply{Token(absl::StrCat("token-", bodies.size()))};
  }};
  env.Set("AZURE_AUTHORITY_HOST", server.Url("/"));
  EXPECT_EQ(ClientSecret("tenant-1", "client-1", "s&cret")->Current()->value,
            "token-1");
  ASSERT_EQ(bodies.size(), 1);
  EXPECT_EQ(Form(bodies[0], "grant_type"), "client_credentials");
  EXPECT_EQ(Form(bodies[0], "client_id"), "client-1");
  EXPECT_EQ(Form(bodies[0], "client_secret"), "s%26cret");
  EXPECT_EQ(Form(bodies[0], "scope"),
            "https%3A%2F%2Fstorage.azure.com%2F.default");

  env.Set("AZURE_TENANT_ID", "tenant-1");
  env.Set("AZURE_CLIENT_ID", "client-2");
  env.Set("AZURE_FEDERATED_TOKEN_FILE",
          directory.Write("federated", "header.payload.signature\n"));
  EXPECT_EQ(Value(Chain("workload_identity")), "token-2");
  EXPECT_EQ(Form(bodies[1], "client_assertion"), "header.payload.signature");
  EXPECT_EQ(Form(bodies[1], "client_assertion_type"),
            "urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer");

  env.Unset("AZURE_FEDERATED_TOKEN_FILE");
  env.Set("AZURE_CLIENT_SECRET", "environment");
  EXPECT_EQ(Value(Chain("env")), "token-3");
  EXPECT_EQ(Form(bodies[2], "client_secret"), "environment");
}

TEST_F(AzureCredentialsTest, StatementsShareTheTokensOfASecret) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string&, const std::string&) {
    return Reply{Token(absl::StrCat("token-", ++calls))};
  }};
  env.Set("AZURE_AUTHORITY_HOST", server.Url(""));
  const duckdb::KeyValueSecret secret{{}, "azure", "service_principal", "s"};
  const auto tokens = [&](const http::Proxy& proxy) {
    return secret.Tokens(proxy, [&] {
      return ClientSecret("tenant-s", "client-s", "secret", proxy);
    });
  };
  EXPECT_EQ(Value(tokens({})), "token-1");
  EXPECT_EQ(Value(tokens({})), "token-1");
  const http::Proxy through{.host = "127.0.0.1", .port = server.Port()};
  EXPECT_EQ(Value(tokens(through)), "token-2");
  EXPECT_EQ(Value(tokens({})), "token-1");
}

TEST_F(AzureCredentialsTest, SignsClientCertificateAssertions) {
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key{EVP_RSA_gen(2048),
                                                          &EVP_PKEY_free};
  std::unique_ptr<X509, decltype(&X509_free)> certificate{X509_new(),
                                                          &X509_free};
  X509_gmtime_adj(X509_getm_notBefore(certificate.get()), 0);
  X509_gmtime_adj(X509_getm_notAfter(certificate.get()), 3600);
  X509_set_pubkey(certificate.get(), key.get());
  X509_sign(certificate.get(), key.get(), EVP_sha256());
  std::unique_ptr<BIO, decltype(&BIO_free)> bio{BIO_new(BIO_s_mem()),
                                                &BIO_free};
  PEM_write_bio_X509(bio.get(), certificate.get());
  PEM_write_bio_PrivateKey(bio.get(), key.get(), nullptr, nullptr, 0, nullptr,
                           nullptr);
  char* data = nullptr;
  const auto size = BIO_get_mem_data(bio.get(), &data);
  const auto path =
    directory.Write("client.pem", {data, static_cast<size_t>(size)});
  unsigned char digest[SHA_DIGEST_LENGTH];
  const auto der_size = i2d_X509(certificate.get(), nullptr);
  std::string der(static_cast<size_t>(der_size), '\0');
  auto* out = reinterpret_cast<unsigned char*>(der.data());
  i2d_X509(certificate.get(), &out);
  SHA1(reinterpret_cast<const unsigned char*>(der.data()), der.size(), digest);
  const auto thumbprint = absl::WebSafeBase64Escape(
    {reinterpret_cast<const char*>(digest), sizeof(digest)});

  Server server{[&](const std::string&, const std::string& body) {
    const std::vector<std::string> parts =
      absl::StrSplit(Form(body, "client_assertion"), '.');
    EXPECT_EQ(parts.size(), 3);
    if (parts.size() == 3) {
      std::string header;
      std::string claims;
      std::string signature;
      absl::WebSafeBase64Unescape(parts[0], &header);
      absl::WebSafeBase64Unescape(parts[1], &claims);
      absl::WebSafeBase64Unescape(parts[2], &signature);
      auto parsed_header = cloud::Json::Parse(header);
      auto parsed = cloud::Json::Parse(claims);
      EXPECT_TRUE(parsed_header && parsed);
      if (parsed_header && parsed) {
        EXPECT_EQ(parsed_header->Text("x5t"), thumbprint);
        EXPECT_EQ(parsed->Text("iss"), "client-\"3\"");
        EXPECT_EQ(parsed->Text("sub"), "client-\"3\"");
        EXPECT_TRUE(
          absl::EndsWith(parsed->Text("aud"), "/tenant-2/oauth2/v2.0/token"));
      }
      std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context{
        EVP_MD_CTX_new(), &EVP_MD_CTX_free};
      const auto message = absl::StrCat(parts[0], ".", parts[1]);
      EXPECT_EQ(EVP_DigestVerifyInit(context.get(), nullptr, EVP_sha256(),
                                     nullptr, key.get()),
                1);
      EXPECT_EQ(EVP_DigestVerify(
                  context.get(),
                  reinterpret_cast<const unsigned char*>(signature.data()),
                  signature.size(),
                  reinterpret_cast<const unsigned char*>(message.data()),
                  message.size()),
                1);
    }
    return Reply{Token("certificate-token")};
  }};
  env.Set("AZURE_AUTHORITY_HOST", server.Url(""));
  EXPECT_EQ(
    ClientCertificate("tenant-2", "client-\"3\"", path)->Current()->value,
    "certificate-token");
  EXPECT_THROW(ClientCertificate("tenant-2", "client-\"3\"",
                                 directory.Write("empty.pem", "nothing")),
               irs::InvalidParameterValue);
}

TEST_F(AzureCredentialsTest, AsksManagedIdentityEndpoints) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string&) {
    ++calls;
    if (head.starts_with("GET /msi?")) {
      EXPECT_EQ(Header(head, "X-IDENTITY-HEADER"), "identity-secret");
      EXPECT_EQ(Form(head, "api-version"), "2019-08-01");
      EXPECT_EQ(Form(head, "resource"), "https%3A%2F%2Fstorage.azure.com");
      EXPECT_EQ(Form(head, "client_id"), "user-assigned");
      return Reply{
        Ok(R"({"access_token": "app-service", "expires_on": "4070908800"})")};
    }
    EXPECT_TRUE(head.starts_with("GET /metadata/identity/oauth2/token?"))
      << head;
    EXPECT_EQ(Header(head, "Metadata"), "true");
    EXPECT_EQ(Form(head, "api-version"), "2018-02-01");
    EXPECT_EQ(Form(head, "msi_res_id"), "%2Fsubscriptions%2Fx");
    return Reply{Ok(R"({"access_token": "imds", "expires_in": "3600"})")};
  }};
  env.Set("IDENTITY_ENDPOINT", server.Url("/msi"));
  env.Set("IDENTITY_HEADER", "identity-secret");
  EXPECT_EQ(Value(Managed({.client_id = "user-assigned"})), "app-service");
  env.Unset("IDENTITY_ENDPOINT");
  env.Unset("IDENTITY_HEADER");
  env.Set("AZURE_POD_IDENTITY_AUTHORITY_HOST", server.Url("/"));
  EXPECT_EQ(Value(Managed({.resource_id = "/subscriptions/x"})), "imds");
  EXPECT_EQ(calls.load(), 2);
}

TEST_F(AzureCredentialsTest, SendsEntraRequestsThroughTheProxyAndMsiDirectly) {
  std::mutex mutex;
  std::vector<std::string> proxied;
  Server proxy{[&](const std::string& head, const std::string&) {
    std::lock_guard lock{mutex};
    proxied.push_back(head.substr(0, head.find(" HTTP/1.1\r\n")));
    return Reply{Token("token-proxied")};
  }};
  Server managed{[&](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.starts_with("GET /msi?")) << head;
    return Reply{Token("token-local")};
  }};
  const http::Proxy through{.host = "127.0.0.1", .port = proxy.Port()};
  env.Set("AZURE_AUTHORITY_HOST", "http://login.invalid");
  EXPECT_EQ(Value(ClientSecret("tenant-p", "client-p", "secret", through)),
            "token-proxied");
  env.Set("AZURE_TENANT_ID", "tenant-p");
  env.Set("AZURE_CLIENT_ID", "client-w");
  env.Set("AZURE_FEDERATED_TOKEN_FILE", directory.Write("federated", "jwt\n"));
  EXPECT_EQ(Value(Chain("workload_identity", through)), "token-proxied");
  env.Set("AZURE_CLIENT_SECRET", "secret");
  EXPECT_EQ(Value(Chain("env", through)), "token-proxied");
  env.Set("IDENTITY_ENDPOINT", managed.Url("/msi"));
  env.Set("IDENTITY_HEADER", "h");
  EXPECT_EQ(Value(Chain("managed_identity", through)), "token-local");
  EXPECT_EQ(managed.Requests(), 1);
  std::lock_guard lock{mutex};
  EXPECT_EQ(proxied,
            std::vector<std::string>(
              3, "POST http://login.invalid/tenant-p/oauth2/v2.0/token"));
}

TEST_F(AzureCredentialsTest, ChainsCliAfterUnavailableSources) {
  const auto bin = directory.Path("bin");
  const auto az = directory.Write(
    "bin/az",
    "#!/bin/sh\n"
    "echo '{\"accessToken\": \"cli-token\", \"expires_on\": 4070908800}'\n");
  ::chmod(az.c_str(), 0755);
  env.Set("PATH", absl::StrCat(bin, ":", cloud::Env("PATH")));
  EXPECT_EQ(Value(Chain("env; workload_identity ;cli")), "cli-token");
  EXPECT_THROW(Chain("cli;nonsense"), irs::InvalidParameterValue);
  EXPECT_THROW(Chain(" ; "), irs::InvalidParameterValue);
  directory.Write("bin/az",
                  "#!/bin/sh\necho 'Please run az login' >&2\nexit 1\n");
  try {
    Value(Chain("env;cli"));
    FAIL();
  } catch (const irs::InvalidAuthorizationSpecification& error) {
    EXPECT_TRUE(absl::StrContains(error.what(), "env: Environment credential"))
      << error.what();
    EXPECT_TRUE(absl::StrContains(error.what(), "Please run az login"))
      << error.what();
  }
}

TEST(AzureConfigTest, ParsesUrlsAndConnectionStrings) {
  using httpfs::azure::ConnectionString;
  using httpfs::azure::Url;
  auto url = Url::Parse("az://container/dir/file.parquet");
  EXPECT_FALSE(url.qualified);
  EXPECT_EQ(url.container, "container");
  EXPECT_EQ(url.path, "dir/file.parquet");
  EXPECT_EQ(url.Root(), "az://container/");
  url = Url::Parse("abfss://fs@account.dfs.core.windows.net/a/b");
  EXPECT_TRUE(url.qualified);
  EXPECT_EQ(url.container, "fs");
  EXPECT_EQ(url.account, "account");
  EXPECT_EQ(url.endpoint, "dfs.core.windows.net");
  EXPECT_EQ(url.path, "a/b");
  EXPECT_EQ(url.Root(), "abfss://account.dfs.core.windows.net/fs/");
  url = Url::Parse("azure://account.blob.core.windows.net/c/x");
  EXPECT_EQ(url.account, "account");
  EXPECT_EQ(url.container, "c");
  EXPECT_THROW(Url::Parse("s3://bucket/key"), irs::InvalidParameterValue);
  EXPECT_THROW(Url::Parse("az://container"), irs::InvalidParameterValue);
  EXPECT_THROW(Url::Parse("az:///x"), irs::InvalidParameterValue);

  auto connection = ConnectionString::Parse(
    "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5;"
    "EndpointSuffix=core.chinacloudapi.cn");
  EXPECT_EQ(connection.blob, "https://acct.blob.core.chinacloudapi.cn");
  EXPECT_EQ(connection.dfs, "https://acct.dfs.core.chinacloudapi.cn");
  EXPECT_EQ(connection.key, "a2V5");
  connection = ConnectionString::Parse("UseDevelopmentStorage=true");
  EXPECT_EQ(connection.account, "devstoreaccount1");
  EXPECT_EQ(connection.blob, "http://127.0.0.1:10000/devstoreaccount1");
  connection = ConnectionString::Parse(
    "BlobEndpoint=https://acct.blob.core.windows.net/;"
    "SharedAccessSignature=?sv=2020&sig=abc%3D");
  EXPECT_EQ(connection.blob, "https://acct.blob.core.windows.net");
  EXPECT_EQ(connection.dfs, "https://acct.dfs.core.windows.net");
  EXPECT_EQ(connection.sas, "sv=2020&sig=abc%3D");
  EXPECT_THROW(ConnectionString::Parse("Nothing=here"),
               irs::InvalidParameterValue);
}

TEST(AzureStoreTest, SpeaksTheDataLakeProtocol) {
  std::mutex mutex;
  std::vector<std::string> requests;
  Server server{[&](const std::string& head, const std::string& body) {
    {
      std::lock_guard lock{mutex};
      requests.push_back(absl::StrCat(head.substr(0, head.find(" HTTP/1.1")),
                                      body.empty() ? "" : " body=", body));
    }
    EXPECT_EQ(Header(head, "x-ms-version"), "2023-11-03");
    if (head.starts_with("GET /fs?resource=filesystem&directory=dir&")) {
      if (Form(head, "continuation").empty()) {
        return Reply{absl::StrCat(
          "HTTP/1.1 200 OK\r\nx-ms-continuation: next\r\nContent-Length: ",
          sizeof(
            R"({"paths":[{"name":"dir/a.csv","contentLength":"5","etag":"0x1","lastModified":"Wed, 09 Dec 2026 10:00:00 GMT"},{"name":"dir/sub","isDirectory":"true","contentLength":"0"},{"name":"other/b.csv","contentLength":"7"}]})") -
            1,
          "\r\n\r\n",
          R"({"paths":[{"name":"dir/a.csv","contentLength":"5","etag":"0x1","lastModified":"Wed, 09 Dec 2026 10:00:00 GMT"},{"name":"dir/sub","isDirectory":"true","contentLength":"0"},{"name":"other/b.csv","contentLength":"7"}]})")};
      }
      return Reply{Ok(R"({"paths":[{"name":"dir/c.csv","contentLength":9}]})")};
    }
    if (head.starts_with("GET /fs?resource=filesystem&directory=missing")) {
      return Reply{"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"};
    }
    if (head.starts_with("PUT /fs/exists?resource=directory")) {
      return Reply{"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\n\r\n"};
    }
    if (head.starts_with("PUT /fs/taken?resource=file")) {
      return Reply{"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\n\r\n"};
    }
    if (head.starts_with("DELETE /fs/gone?")) {
      return Reply{"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"};
    }
    if (head.starts_with("PATCH ") && Form(head, "action") == "flush") {
      return Reply{
        "HTTP/1.1 200 OK\r\nETag: \"0xflushed\"\r\nContent-Length: 0\r\n\r\n"};
    }
    return Reply{"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n"};
  }};
  httpfs::azure::Config config{
    .base = server.Url(""),
    .account = "acct",
    .auth = httpfs::azure::AuthKind::Sas,
    .sas = "sv=1&sig=s",
  };
  config.options.retries = 0;
  auto url =
    httpfs::azure::Url::Parse("abfss://fs@acct.dfs.core.windows.net/dir/a.csv");
  httpfs::azure::AzureStore store{config,
                                  httpfs::azure::Service::Dfs,
                                  url,
                                  nullptr,
                                  "abfss://fs@acct.dfs.core.windows.net/",
                                  {.block_size = 8 << 20}};

  httpfs::ListPage page;
  store.List("dir/", true, {}, 0, page);
  ASSERT_EQ(page.objects.size(), 1);
  EXPECT_EQ(page.objects[0].key, "dir/a.csv");
  EXPECT_EQ(page.objects[0].size, 5);
  EXPECT_EQ(page.objects[0].etag, "\"0x1\"");
  ASSERT_EQ(page.prefixes.size(), 1);
  EXPECT_EQ(page.prefixes[0], "dir/sub/");
  EXPECT_EQ(page.token, "next");
  store.List("dir/", false, "next", 0, page);
  ASSERT_EQ(page.objects.size(), 1);
  EXPECT_EQ(page.objects[0].size, 9);
  EXPECT_TRUE(page.token.empty());
  store.List("missing/x", false, {}, 0, page);
  EXPECT_TRUE(page.objects.empty());

  EXPECT_TRUE(store.MakeDirectory("made"));
  EXPECT_FALSE(store.MakeDirectory("exists"));
  EXPECT_FALSE(store.TryDelete("gone", true));
  ASSERT_SQL_ERROR(std::ignore = store.UploadBegin("taken", false, true),
                   ERRCODE_DUPLICATE_FILE);

  const std::string first = "hello ";
  const std::string second = "world";
  const std::span<const char> one{first};
  const std::span<const char> two{second};
  EXPECT_EQ(store.UploadBegin("out.csv", false, true), "created");
  store.Upload("out.csv", "created", 2, first.size(), {&two, 1}, 0, false);
  store.Upload("out.csv", "created", 1, 0, {&one, 1}, 0, false);
  const httpfs::UploadPart parts[] = {{"1"}, {"2"}};
  EXPECT_EQ(
    store.UploadComplete("out.csv", "created", parts, 0, 11, false, true, true),
    "\"0xflushed\"");
  EXPECT_EQ(store.Put("small.csv", {&one, 1}, 0, false, false),
            "\"0xflushed\"");

  std::lock_guard lock{mutex};
  const std::vector<std::string> expected = {
    "PUT /fs/made?resource=directory&sv=1&sig=s",
    "PUT /fs/exists?resource=directory&sv=1&sig=s",
    "DELETE /fs/gone?recursive=true&sv=1&sig=s",
    "PUT /fs/taken?resource=file&sv=1&sig=s",
    "PUT /fs/out.csv?resource=file&sv=1&sig=s",
    "PATCH /fs/out.csv?action=append&position=6&sv=1&sig=s body=world",
    "PATCH /fs/out.csv?action=append&position=0&sv=1&sig=s body=hello ",
    "PATCH /fs/out.csv?action=flush&position=11&close=true&sv=1&sig=s",
    "PUT /fs/small.csv?resource=file&sv=1&sig=s",
    "PATCH /fs/small.csv?action=append&position=0&sv=1&sig=s body=hello ",
    "PATCH /fs/small.csv?action=flush&position=6&close=true&sv=1&sig=s",
  };
  ASSERT_GE(requests.size(), expected.size());
  EXPECT_EQ(
    std::vector<std::string>(requests.end() - expected.size(), requests.end()),
    expected);
}

TEST(AzureStoreTest, ListsAndCommitsBlockBlobs) {
  std::mutex mutex;
  std::vector<std::string> requests;
  Server server{[&](const std::string& head, const std::string& body) {
    {
      std::lock_guard lock{mutex};
      requests.push_back(absl::StrCat(head.substr(0, head.find(" HTTP/1.1")),
                                      body.empty() ? "" : " body=", body));
    }
    EXPECT_TRUE(absl::StartsWith(Header(head, "Authorization"), "Bearer "))
      << head;
    if (head.starts_with("GET /c?restype=container&comp=list")) {
      return Reply{
        Ok("<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults>"
           "<Blobs><Blob><Name>d/x.csv</Name><Properties>"
           "<Last-Modified>Wed, 09 Dec 2026 10:00:00 GMT</Last-Modified>"
           "<Etag>0x8D</Etag><Content-Length>42</Content-Length></Properties>"
           "</Blob><BlobPrefix><Name>d/e/</Name></BlobPrefix></Blobs>"
           "<NextMarker>m2</NextMarker></EnumerationResults>")};
    }
    if (head.starts_with("PUT /c/d/?") || head.starts_with("PUT /c/d/ ")) {
      return Reply{"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\n\r\n"};
    }
    if (head.starts_with("HEAD /c/d/")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nx-ms-meta-duckdb_create_id: other\r\n"
        "Content-Length: 0\r\n\r\n"};
    }
    return Reply{
      "HTTP/1.1 201 Created\r\nETag: \"0xblob\"\r\nContent-Length: 0\r\n\r\n"};
  }};
  httpfs::azure::Config config{
    .base = server.Url(""),
    .account = "acct",
    .auth = httpfs::azure::AuthKind::Bearer,
    .bearer = "static-token",
  };
  config.options.retries = 0;
  auto url = httpfs::azure::Url::Parse("az://c/d/x.csv");
  httpfs::azure::AzureStore store{config,
                                  httpfs::azure::Service::Blob,
                                  url,
                                  nullptr,
                                  "az://c/d/x.csv",
                                  {.block_size = 8 << 20, .commit_every = 3}};
  EXPECT_EQ(store.Display("d/x.csv"), "az://c/d/x.csv");
  const auto policy = store.Policy();
  EXPECT_EQ(policy.min_part, 8 << 20);
  EXPECT_EQ(policy.commit_every, 3);
  EXPECT_TRUE(policy.incremental);

  httpfs::ListPage page;
  store.List("d/", true, "m1", 5, page);
  ASSERT_EQ(page.objects.size(), 1);
  EXPECT_EQ(page.objects[0].key, "d/x.csv");
  EXPECT_EQ(page.objects[0].size, 42);
  EXPECT_EQ(page.objects[0].etag, "\"0x8D\"");
  ASSERT_EQ(page.prefixes.size(), 1);
  EXPECT_EQ(page.prefixes[0], "d/e/");
  EXPECT_EQ(page.token, "m2");
  EXPECT_FALSE(store.MakeDirectory("d/"));

  const std::string data = "abc";
  const std::span<const char> piece{data};
  EXPECT_EQ(store.UploadBegin("d/y.csv", false, false), "blocks");
  const auto part =
    store.Upload("d/y.csv", "blocks", 1, 0, {&piece, 1}, 0, false);
  EXPECT_EQ(part.id, "AAAAAA==");
  const httpfs::UploadPart parts[] = {part};
  EXPECT_EQ(
    store.UploadComplete("d/y.csv", "blocks", parts, 0, 3, false, false, true),
    "\"0xblob\"");

  std::lock_guard lock{mutex};
  ASSERT_GE(requests.size(), 5);
  EXPECT_EQ(requests[0],
            "GET /c?restype=container&comp=list&prefix=d%2F&delimiter=%2F&"
            "marker=m1&maxresults=5");
  EXPECT_TRUE(requests[1].starts_with("PUT /c/d/")) << requests[1];
  EXPECT_TRUE(requests[2].starts_with("HEAD /c/d/")) << requests[2];
  EXPECT_EQ(requests[3],
            "PUT /c/d/y.csv?comp=block&blockid=AAAAAA%3D%3D body=abc");
  EXPECT_EQ(requests[4],
            "PUT /c/d/y.csv?comp=blocklist body=<?xml version=\"1.0\" "
            "encoding=\"utf-8\"?><BlockList><Latest>AAAAAA==</Latest>"
            "</BlockList>");
}

}  // namespace
}  // namespace irs::azure
