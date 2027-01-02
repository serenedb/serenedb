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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "server/remote/files/http_file_system.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/utils/system/environment.hpp"
#include "tests/server/network/http/test_server.hpp"

namespace irs::httpfs {
namespace {

using http::test::Certificate;
using http::test::Reply;
using http::test::Server;

struct Seen {
  std::string method;
  std::string target;
  std::string head;
};

class Objects {
 public:
  explicit Objects(const Certificate* tls = nullptr)
    : _server{[this](const std::string& head, const std::string& body) {
                return Serve(head, body);
              },
              tls} {}

  void Add(std::string path, std::string body, std::string headers = {}) {
    std::lock_guard lock{_mutex};
    _headers[path] = std::move(headers);
    _objects[std::move(path)] = std::move(body);
  }

  std::vector<Seen> Requests() {
    std::lock_guard lock{_mutex};
    return _seen;
  }

  std::string Endpoint() const {
    const auto url = _server.Url("");
    return url.substr(url.find("://") + 3);
  }
  std::string Url(std::string_view path) const { return _server.Url(path); }

  bool ignore_range = false;
  bool forbid_head = false;
  int together = 0;
  std::atomic<bool> apart = false;
  bool change_etag = false;
  std::string version;

 private:
  Reply Serve(const std::string& head, const std::string& body) {
    const std::vector<std::string> line = absl::StrSplit(
      head.substr(0, head.find("\r\n")), absl::MaxSplits(' ', 2));
    if (line[0] == "GET" && absl::StrContains(head, "\r\nRange: ")) {
      std::unique_lock wait{_gate};
      ++_arrived;
      _arrival.notify_all();
      if (together != 0 &&
          !_arrival.wait_for(wait, std::chrono::seconds{2},
                             [&] { return _arrived >= together; })) {
        apart = true;
      }
    }
    std::lock_guard lock{_mutex};
    _seen.push_back({line[0], line[1], head});
    const auto& method = line[0];
    auto path = line[1].substr(0, line[1].find('?'));
    if (method == "PUT") {
      const auto copy = head.find("\r\nx-amz-copy-source: ");
      if (copy == std::string::npos) {
        _objects[path] = body;
        return Reply{"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"};
      }
      const auto begin =
        copy + std::string_view{"\r\nx-amz-copy-source: "}.size();
      const auto source = head.substr(begin, head.find("\r\n", begin) - begin);
      auto it = _objects.find(source);
      if (it == _objects.end()) {
        return Reply{"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"};
      }
      _objects[path] = it->second;
      constexpr std::string_view kCopied =
        "<CopyObjectResult><ETag>\"copy\"</ETag></CopyObjectResult>";
      return Reply{absl::StrCat("HTTP/1.1 200 OK\r\nContent-Length: ",
                                kCopied.size(), "\r\n\r\n", kCopied)};
    }
    if (method == "DELETE") {
      _objects.erase(path);
      return Reply{"HTTP/1.1 204 No Content\r\n\r\n"};
    }
    auto it = _objects.find(path);
    if (it == _objects.end()) {
      return Reply{"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"};
    }
    if (method == "HEAD" && forbid_head) {
      return Reply{"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"};
    }
    const auto& content = it->second;
    auto etag = absl::StrCat("\"e", change_etag ? _seen.size() : 1, "\"");
    std::string headers =
      absl::StrCat("ETag: ", etag, "\r\nAccept-Ranges: bytes\r\n",
                   "Last-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\n");
    if (!version.empty()) {
      absl::StrAppend(&headers, "x-amz-version-id: ", version, "\r\n");
    }
    headers += _headers[path];
    std::string_view part = content;
    std::string status = "200 OK";
    const auto range = head.find("\r\nRange: bytes=");
    if (method == "GET" && range != std::string::npos && !ignore_range) {
      const auto begin = range + 15;
      const std::vector<std::string> bounds = absl::StrSplit(
        head.substr(begin, head.find("\r\n", begin) - begin), '-');
      size_t from = 0;
      size_t to = 0;
      EXPECT_TRUE(absl::SimpleAtoi(bounds[0], &from));
      EXPECT_TRUE(absl::SimpleAtoi(bounds[1], &to));
      to = std::min(to, content.size() - 1);
      part = part.substr(from, to - from + 1);
      status = "206 Partial Content";
      absl::StrAppend(&headers, "Content-Range: bytes ", from, "-", to, "/",
                      content.size(), "\r\n");
    }
    auto reply = absl::StrCat("HTTP/1.1 ", status, "\r\n", headers,
                              "Content-Length: ", part.size(), "\r\n\r\n");
    if (method != "HEAD") {
      reply.append(part);
    }
    return Reply{std::move(reply)};
  }

  std::mutex _gate;
  std::condition_variable _arrival;
  int _arrived = 0;
  std::mutex _mutex;
  std::map<std::string, std::string> _objects;
  std::map<std::string, std::string> _headers;
  std::vector<Seen> _seen;
  Server _server;
};

std::string Execute(duckdb::Connection& connection, const std::string& sql) {
  auto result = connection.Query(sql);
  if (result->HasError()) {
    return result->GetError();
  }
  std::string out;
  while (auto chunk = result->FetchRaw()) {
    for (duckdb::idx_t row = 0; row != chunk->size(); ++row) {
      for (duckdb::idx_t column = 0; column != chunk->ColumnCount(); ++column) {
        absl::StrAppend(&out, chunk->GetValue(column, row).ToString(), "\t");
      }
      out += '\n';
    }
  }
  return out;
}

void CreateAzureSecret(duckdb::Connection& connection, std::string_view name,
                       std::string_view key, std::string_view proxy,
                       std::string_view scope,
                       std::string_view kind = "SECRET") {
  Execute(connection,
          absl::StrCat("CREATE OR REPLACE ", kind, " ", name,
                       " (TYPE azure, CONNECTION_STRING "
                       "'DefaultEndpointsProtocol=http;AccountName=account;"
                       "AccountKey=",
                       key,
                       ";BlobEndpoint=http://files.invalid/account;', "
                       "HTTP_PROXY '",
                       proxy, "', SCOPE '", scope, "')"));
}

bool Has(const Seen& seen, std::string_view header) {
  return absl::StrContains(seen.head, absl::StrCat("\r\n", header, "\r\n"));
}

constexpr std::string_view kAssumedRole =
  "<AssumeRoleResponse><AssumeRoleResult><Credentials>"
  "<AccessKeyId>key-assumed</AccessKeyId>"
  "<SecretAccessKey>secret-assumed</SecretAccessKey>"
  "<SessionToken>token-assumed</SessionToken>"
  "<Expiration>2099-01-01T00:00:00Z</Expiration>"
  "</Credentials></AssumeRoleResult></AssumeRoleResponse>";

TEST(HttpfsTest, ReadsHuggingFaceFromAnotherHub) {
  tests::Environment env;
  env.Unset("HF_ENDPOINT");
  Objects hub;
  hub.Add("/datasets/owner/repo/resolve/main/data/a.csv", "x\n1\n");
  hub.Add("/api/datasets/owner/repo/tree/main/data",
          R"([{"type": "file", "path": "data/a.csv", "size": 4}])");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection, absl::StrCat("SET hf_endpoint = '", hub.Url("/"), "'"));
  {
    const auto output = Execute(
      *connection,
      "SELECT sum(x) FROM read_csv('hf://datasets/owner/repo/data/*.csv')");
    EXPECT_TRUE(absl::StrContains(output, "1")) << output;
  }
  Execute(*connection, "RESET hf_endpoint");
  env.Set("HF_ENDPOINT", hub.Url(""));
  {
    const auto output = Execute(
      *connection,
      "SELECT content FROM read_text('hf://datasets/owner/repo/data/a.csv')");
    EXPECT_TRUE(absl::StrContains(output, "x")) << output;
  }
  bool listed = false;
  for (const auto& seen : hub.Requests()) {
    listed |=
      seen.target.starts_with("/api/datasets/owner/repo/tree/main/data");
  }
  EXPECT_TRUE(listed);
}

TEST(HttpfsTest, HuggingFaceListingFollowsALinkWithTrailingSeparators) {
  tests::Environment env;
  env.Unset("HF_ENDPOINT");
  Objects hub;
  hub.Add("/api/datasets/owner/repo/tree/main/data",
          R"([{"type": "file", "path": "data/a.csv"}])",
          absl::StrCat("Link: <",
                       hub.Url("/api/datasets/owner/repo/tree/main/page-2"),
                       ">; rel=\"next\";,\r\n"));
  hub.Add("/api/datasets/owner/repo/tree/main/page-2",
          R"([{"type": "file", "path": "data/b.csv"}])");
  hub.Add("/datasets/owner/repo/resolve/main/data/a.csv", "x\n1\n");
  hub.Add("/datasets/owner/repo/resolve/main/data/b.csv", "x\n2\n");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection, absl::StrCat("SET hf_endpoint = '", hub.Url("/"), "'"));
  const auto output = Execute(
    *connection,
    "SELECT sum(x) FROM read_csv('hf://datasets/owner/repo/data/*.csv')");
  Execute(*connection, "RESET hf_endpoint");
  EXPECT_EQ(output, "3\t\n");
}

TEST(HttpfsTest, HuggingFaceGlobListsOnlyDirectoriesItCanMatch) {
  tests::Environment env;
  env.Unset("HF_ENDPOINT");
  Objects hub;
  constexpr std::string_view kTree = "/api/datasets/owner/repo/tree/main";
  hub.Add(std::string{kTree},
          R"([{"type": "directory", "path": "en"},
              {"type": "directory", "path": "fr"},
              {"type": "file", "path": "README.md"}])");
  hub.Add(absl::StrCat(kTree, "/en"),
          R"([{"type": "directory", "path": "en/train"},
              {"type": "directory", "path": "en/test"}])");
  hub.Add(absl::StrCat(kTree, "/fr"),
          R"([{"type": "directory", "path": "fr/test"}])");
  hub.Add(absl::StrCat(kTree, "/en/train"),
          R"([{"type": "file", "path": "en/train/a.csv"},
              {"type": "directory", "path": "en/train/deep"}])");
  for (const auto* directory : {"/en/test", "/fr/test", "/en/train/deep"}) {
    hub.Add(absl::StrCat(kTree, directory), "[]");
  }
  hub.Add("/datasets/owner/repo/resolve/main/en/train/a.csv", "x\n7\n");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection, absl::StrCat("SET hf_endpoint = '", hub.Url("/"), "'"));
  const auto output = Execute(
    *connection,
    "SELECT sum(x) FROM read_csv('hf://datasets/owner/repo/*/train/*.csv')");
  EXPECT_TRUE(absl::StrContains(output, "7")) << output;
  Execute(*connection, "RESET hf_endpoint");
  std::vector<std::string> listed;
  for (const auto& seen : hub.Requests()) {
    if (seen.target.starts_with(kTree)) {
      listed.push_back(seen.target.substr(kTree.size()));
    }
  }
  std::sort(listed.begin(), listed.end());
  EXPECT_EQ(listed, (std::vector<std::string>{"", "/en", "/en/train", "/fr"}));
}

TEST(HttpfsTest, SignsGcssPathsForCloudStorage) {
  Objects store;
  store.Add("/bucket/file.txt", "hello");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_gcss (TYPE gcs, KEY_ID "
                 "'k', SECRET 's', ENDPOINT '",
                 store.Endpoint(), "', URL_STYLE 'path', USE_SSL false)"));
  {
    const auto output = Execute(
      *connection, "SELECT content FROM read_text('gcss://bucket/file.txt')");
    EXPECT_TRUE(absl::StrContains(output, "hello")) << output;
  }
  Execute(*connection, "DROP SECRET httpfs_gcss");
  auto requests = store.Requests();
  ASSERT_FALSE(requests.empty());
  for (const auto& seen : requests) {
    EXPECT_TRUE(seen.target.starts_with("/bucket/file.txt")) << seen.target;
    EXPECT_TRUE(
      absl::StrContains(seen.head, "Authorization: AWS4-HMAC-SHA256"));
  }
}

TEST(HttpfsTest, AsksForTheTokenOfASecretOnce) {
  tests::Environment env;
  tests::Directory directory;
  Server tokens{[](const std::string&, const std::string&) {
    return Reply{
      http::test::Ok(R"({"access_token": "ya29.once", "expires_in": 3599})")};
  }};
  env.Set(
    "GOOGLE_APPLICATION_CREDENTIALS",
    directory.Write(
      "adc.json", absl::StrCat(R"({"type": "authorized_user", "client_id": "c",
                             "client_secret": "s", "refresh_token": "r",
                             "token_uri": ")",
                               tokens.Url("/token"), R"("})")));
  Objects store;
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_token (TYPE gcs, PROVIDER "
                 "credential_chain, ENDPOINT '",
                 store.Endpoint(), "', URL_STYLE 'path', USE_SSL false)"));
  for (const auto* name : {"a", "b", "c"}) {
    store.Add(absl::StrCat("/bucket/", name), name);
    const auto output =
      Execute(*connection, absl::StrCat("SELECT content || '!' FROM "
                                        "read_text('gcss://bucket/",
                                        name, "')"));
    EXPECT_TRUE(absl::StrContains(output, absl::StrCat(name, "!"))) << output;
  }
  Execute(*connection, "DROP SECRET httpfs_token");
  EXPECT_EQ(tokens.Requests(), 1);
  const auto requests = store.Requests();
  EXPECT_GE(requests.size(), 3);
  for (const auto& seen : requests) {
    EXPECT_TRUE(Has(seen, "Authorization: Bearer ya29.once")) << seen.head;
  }
}

TEST(HttpfsTest, SendsNoTokenWhenTheSecretHasNull) {
  Objects store;
  store.Add("/file.txt", "hello");
  duckdb::Connection connection;
  const auto created = connection.Query(
    absl::StrCat("CREATE SECRET httpfs_null (TYPE http, BEARER_TOKEN NULL, "
                 "HTTP_PROXY NULL, VERIFY_SSL NULL, EXTRA_HTTP_HEADERS NULL, "
                 "SCOPE '",
                 store.Url(""), "')"));
  EXPECT_FALSE(created->HasError()) << created->GetError();
  EXPECT_EQ(Execute(connection, absl::StrCat("SELECT content FROM read_text('",
                                             store.Url("/file.txt"), "')")),
            "hello\t\n");
  Execute(connection, "DROP SECRET httpfs_null");
  const auto requests = store.Requests();
  ASSERT_FALSE(requests.empty());
  for (const auto& seen : requests) {
    EXPECT_FALSE(absl::StrContains(seen.head, "\r\nAuthorization: "))
      << seen.head;
  }
}

TEST(HttpfsTest, TakesTheEnvironmentWhenTheSecretHasNull) {
  tests::Environment env;
  env.Set("http_proxy_username", "somebody");
  duckdb::Connection connection;
  const auto created = connection.Query(
    "CREATE SECRET httpfs_env (TYPE http, PROVIDER env, "
    "HTTP_PROXY_USERNAME NULL)");
  EXPECT_FALSE(created->HasError()) << created->GetError();
  const auto listed = Execute(
    connection,
    "SELECT secret_string FROM sdb_secrets() WHERE name = 'httpfs_env'");
  Execute(connection, "DROP SECRET httpfs_env");
  EXPECT_TRUE(absl::StrContains(listed, "http_proxy_username=somebody"))
    << listed;
}

TEST(HttpfsTest, TakesTheSettingWhenTheSecretHasNull) {
  Objects store;
  store.Add("/bucket/file.txt", "hello");
  duckdb::Connection connection;
  const auto created = connection.Query(
    absl::StrCat("CREATE SECRET httpfs_region (TYPE s3, KEY_ID 'k', "
                 "SECRET 's', REGION NULL, URL_STYLE 'path', "
                 "USE_SSL false, ENDPOINT '",
                 store.Endpoint(), "')"));
  EXPECT_FALSE(created->HasError()) << created->GetError();
  Execute(connection, "SET s3_region = 'eu-null-1'");
  EXPECT_EQ(Execute(connection,
                    "SELECT content FROM read_text('s3://bucket/file.txt')"),
            "hello\t\n");
  Execute(connection, "DROP SECRET httpfs_region");
  const auto requests = store.Requests();
  ASSERT_FALSE(requests.empty());
  for (const auto& seen : requests) {
    EXPECT_TRUE(absl::StrContains(seen.head, "/eu-null-1/s3/aws4_request"))
      << seen.head;
  }
}

TEST(HttpfsTest, ReopensAGcsObjectAtTheGenerationOfItsVersionTag) {
  Objects store;
  for (const auto* name : {"/bucket/a.bin", "/bucket/b.bin", "/bucket/c.bin"}) {
    store.Add(name, std::string(4096, 'x'));
  }
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_generation (TYPE gcs, KEY_ID "
                 "'k', SECRET 's', ENDPOINT '",
                 store.Endpoint(), "', URL_STYLE 'path', USE_SSL false)"));
  auto& context = *connection->context;
  const auto reopen = [&](std::string_view object, std::string_view option,
                          const std::string& value, std::string_view tag) {
    std::string reported;
    context.RunFunctionInTransaction([&] {
      duckdb::OpenFileInfo file{absl::StrCat("gcss://bucket/", object)};
      file.extended_info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
      auto& listed = *file.extended_info;
      listed.file_size = 4096;
      listed.last_modified = duckdb::timestamp_t{1704067200000000};
      listed.etag = std::string{tag};
      if (!option.empty()) {
        listed.options[std::string{option}] = duckdb::Value(value);
      }
      auto handle = duckdb::FileSystem::GetFileSystem(context).OpenFile(
        file, duckdb::FileFlags::FILE_FLAGS_READ);
      std::vector<char> data(16);
      handle->Read(data.data(), data.size(), 0);
      reported = handle->Stats().version_tag;
    });
    return std::pair{store.Requests().back(), reported};
  };
  {
    const auto [seen, tag] =
      reopen("a.bin", {}, {}, "gcs-generation:1765756800000001");
    EXPECT_TRUE(Has(seen, "x-goog-if-generation-match: 1765756800000001"))
      << seen.head;
    EXPECT_FALSE(absl::StrContains(seen.head, "\r\nIf-Match: ")) << seen.head;
    EXPECT_EQ("gcs-generation:1765756800000001", tag);
  }
  {
    const auto [seen, tag] =
      reopen("b.bin", "gcs_generation", "7", "gcs-generation:9");
    EXPECT_TRUE(Has(seen, "x-goog-if-generation-match: 7")) << seen.head;
    EXPECT_EQ("gcs-generation:7", tag);
  }
  {
    const auto [seen, tag] = reopen("c.bin", {}, {}, "\"e1\"");
    EXPECT_TRUE(Has(seen, "If-Match: \"e1\"")) << seen.head;
    EXPECT_FALSE(absl::StrContains(seen.head, "x-goog-if-generation-match"))
      << seen.head;
    EXPECT_EQ("\"e1\"", tag);
  }
  Execute(*connection, "DROP SECRET httpfs_generation");
}

TEST(HttpfsTest, SendsEncryptionAndPayerHeaders) {
  Certificate certificate;
  Objects store{&certificate};
  store.Add("/bucket/sealed.txt", "sealed");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection,
          absl::StrCat("SET ca_cert_file = '", certificate.path, "'"));
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_kms (TYPE s3, KEY_ID 'k', SECRET 's', "
                 "REGION 'us-east-1', ENDPOINT '",
                 store.Endpoint(),
                 "', URL_STYLE 'path', KMS_KEY_ID 'alias/data', "
                 "REQUESTER_PAYS true, SCOPE 's3://bucket/kms')"));
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_ssec (TYPE s3, KEY_ID 'k', SECRET 's', "
                 "REGION 'us-east-1', ENDPOINT '",
                 store.Endpoint(),
                 "', URL_STYLE 'path', SSE_C_KEY "
                 "'MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=', SCOPE "
                 "'s3://bucket/sealed.txt')"));
  {
    const auto output = Execute(
      *connection,
      "COPY (SELECT 42 AS x) TO 's3://bucket/kms/out.csv' (FORMAT csv)");
    EXPECT_FALSE(absl::StrContains(output, "Error")) << output;
  }
  {
    const auto output = Execute(
      *connection, "SELECT content FROM read_text('s3://bucket/sealed.txt')");
    EXPECT_TRUE(absl::StrContains(output, "sealed")) << output;
  }
  Execute(*connection, "DROP SECRET httpfs_kms");
  Execute(*connection, "DROP SECRET httpfs_ssec");
  Execute(*connection, "RESET ca_cert_file");
  bool put = false;
  bool read = false;
  for (const auto& seen : store.Requests()) {
    if (seen.method == "PUT") {
      put = true;
      EXPECT_TRUE(Has(seen, "x-amz-server-side-encryption: aws:kms"));
      EXPECT_TRUE(
        Has(seen, "x-amz-server-side-encryption-aws-kms-key-id: alias/data"));
      EXPECT_TRUE(Has(seen, "x-amz-request-payer: requester"));
    } else if (seen.target.starts_with("/bucket/sealed.txt")) {
      read = true;
      EXPECT_TRUE(
        Has(seen, "x-amz-server-side-encryption-customer-algorithm: AES256"));
      EXPECT_TRUE(absl::StrContains(
        seen.head, "x-amz-server-side-encryption-customer-key-md5: "));
    }
  }
  EXPECT_TRUE(put);
  EXPECT_TRUE(read);
}

TEST(HttpfsTest, PinsVersionsAndChecksTheEtag) {
  Objects store;
  store.Add("/bucket/data.csv", "x\n1\n2\n");
  store.version = "v7";
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_versions (TYPE s3, KEY_ID 'k', "
                 "SECRET 's', REGION 'us-east-1', ENDPOINT '",
                 store.Endpoint(), "', URL_STYLE 'path', USE_SSL false)"));
  Execute(*connection, "SET s3_version_id_pinning = true");
  {
    const auto output = Execute(
      *connection, "SELECT sum(x) FROM read_csv('s3://bucket/data.csv')");
    EXPECT_TRUE(absl::StrContains(output, "3")) << output;
  }
  Execute(*connection, "RESET s3_version_id_pinning");
  bool pinned = false;
  for (const auto& seen : store.Requests()) {
    pinned |=
      seen.method == "GET" && absl::StrContains(seen.target, "versionId=v7");
  }
  EXPECT_TRUE(pinned);
  Execute(*connection, "SET s3_enable_deprecated_url_parameters = true");
  {
    const auto output = Execute(
      *connection,
      "SELECT content FROM read_text('s3://bucket/data.csv?s3_version_id=v3')");
    EXPECT_TRUE(absl::StrContains(output, "x")) << output;
  }
  Execute(*connection, "RESET s3_enable_deprecated_url_parameters");
  bool explicit_version = false;
  for (const auto& seen : store.Requests()) {
    explicit_version |= absl::StrContains(seen.target, "versionId=v3");
  }
  EXPECT_TRUE(explicit_version);

  store.change_etag = true;
  {
    const auto output = Execute(
      *connection, "SELECT sum(x) FROM read_csv('s3://bucket/data.csv')");
    EXPECT_TRUE(absl::StrContains(output, "ETag")) << output;
  }
  Execute(*connection, "SET unsafe_disable_etag_checks = true");
  {
    const auto output = Execute(
      *connection, "SELECT sum(x) FROM read_csv('s3://bucket/data.csv')");
    EXPECT_TRUE(absl::StrContains(output, "3")) << output;
  }
  Execute(*connection, "RESET unsafe_disable_etag_checks");
  Execute(*connection, "DROP SECRET httpfs_versions");
}

TEST(HttpfsTest, TakesUrlParametersOnlyWhenEnabled) {
  Objects store;
  store.Add("/bucket/data.txt", "parsed");
  store.Add("/bucket/data.txt%3Fs3_access_key_id%3Durl", "literal");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_parameters (TYPE s3, KEY_ID 'k', "
                 "SECRET 's', REGION 'us-east-1', ENDPOINT '",
                 store.Endpoint(), "', URL_STYLE 'path', USE_SSL false)"));
  const std::string read =
    "SELECT content FROM "
    "read_text('s3://bucket/data.txt?s3_access_key_id=url')";
  const std::string missing =
    "SELECT content FROM read_text('s3://bucket/missing.txt?s3_region=x')";
  constexpr std::string_view kHint =
    "opt in with SET s3_enable_deprecated_url_parameters = true";
  const auto literal = Execute(*connection, read);
  const auto refused = Execute(*connection, missing);
  Execute(*connection, "SET s3_enable_deprecated_url_parameters = true");
  const auto parsed = Execute(*connection, read);
  const auto failed = Execute(*connection, missing);
  Execute(*connection, "RESET s3_enable_deprecated_url_parameters");
  const auto again = Execute(*connection, read);
  Execute(*connection, "DROP SECRET httpfs_parameters");
  EXPECT_TRUE(absl::StrContains(literal, "literal")) << literal;
  EXPECT_TRUE(absl::StrContains(refused, kHint)) << refused;
  EXPECT_TRUE(absl::StrContains(parsed, "parsed")) << parsed;
  EXPECT_TRUE(absl::StrContains(failed, "404")) << failed;
  EXPECT_FALSE(absl::StrContains(failed, kHint)) << failed;
  EXPECT_TRUE(absl::StrContains(again, "literal")) << again;
  for (const auto& seen : store.Requests()) {
    const bool from_url = seen.target == "/bucket/data.txt";
    EXPECT_EQ(absl::StrContains(seen.head, "Credential=url/"), from_url)
      << seen.target;
  }
}

TEST(HttpfsTest, DownloadsWholeFilesWhenRangesAreIgnored) {
  tests::Directory directory;
  auto connection = std::make_unique<duckdb::Connection>();
  const auto local = directory.Path("data.parquet");
  Execute(*connection,
          absl::StrCat("COPY (SELECT range AS x FROM range(1000000)) TO '",
                       local, "' (FORMAT parquet)"));
  std::ifstream file{local, std::ios::binary};
  std::string bytes{std::istreambuf_iterator<char>{file}, {}};
  ASSERT_FALSE(bytes.empty());
  Objects store;
  store.Add("/files/data.parquet", bytes);
  store.ignore_range = true;
  store.forbid_head = true;
  auto query = [&](std::string_view path) {
    return absl::StrCat("SELECT sum(x) FROM read_parquet('", store.Url(path),
                        "')");
  };
  {
    const auto output = Execute(*connection, query("/files/data.parquet"));
    EXPECT_TRUE(absl::StrContains(output, "499999500000")) << output;
  }
  store.ignore_range = false;
  store.forbid_head = false;
  store.Add("/files/whole.parquet", bytes);
  Execute(*connection, "SET force_download = true");
  const auto before = store.Requests().size();
  {
    const auto output = Execute(*connection, query("/files/whole.parquet"));
    EXPECT_TRUE(absl::StrContains(output, "499999500000")) << output;
  }
  Execute(*connection, "RESET force_download");
  auto requests = store.Requests();
  for (size_t i = before; i != requests.size(); ++i) {
    EXPECT_FALSE(absl::StrContains(requests[i].head, "\r\nRange: "))
      << requests[i].head;
  }
}

TEST(HttpfsTest, KeepsDataAsLongAsTheHeadersOfItsResponseAllow) {
  Objects store;
  auto connection = std::make_unique<duckdb::Connection>();
  const auto now = absl::Now();
  const auto date = [&](std::string_view name, absl::Duration offset) {
    return absl::StrCat(name, ": ",
                        absl::FormatTime("%a, %d %b %Y %H:%M:%S GMT",
                                         now + offset, absl::UTCTimeZone()),
                        "\r\n");
  };
  size_t files = 0;
  const auto kept = [&](std::string headers) {
    const auto path = absl::StrCat("/files/", ++files, ".csv");
    store.Add(path, "x\n1\n2\n", std::move(headers));
    const auto reads = [&] {
      const auto output = Execute(
        *connection,
        absl::StrCat("SELECT sum(x) FROM read_csv('", store.Url(path), "')"));
      EXPECT_EQ(output, "3\t\n");
      return absl::c_count_if(store.Requests(), [&](const Seen& seen) {
        return seen.method == "GET" && seen.target == path;
      });
    };
    const auto first = reads();
    EXPECT_NE(first, 0);
    return reads() == first;
  };
  constexpr auto kHour = absl::Hours(1);
  EXPECT_TRUE(kept(""));
  EXPECT_TRUE(kept("Cache-Control: max-age=3600\r\n"));
  EXPECT_FALSE(kept("Cache-Control: max-age=0\r\n"));
  EXPECT_FALSE(kept("Cache-Control: max-age=soon\r\n"));
  EXPECT_TRUE(kept("Cache-Control: max-age=0, s-maxage=3600\r\n"));
  EXPECT_FALSE(kept("Cache-Control: max-age=3600, s-maxage=0\r\n"));
  EXPECT_FALSE(kept("Cache-Control: max-age=3600\r\nAge: 3600\r\n"));
  EXPECT_FALSE(kept("Cache-Control: max-age=3600\r\n" + date("Date", -kHour)));
  EXPECT_TRUE(kept("Cache-Control: max-age=7200\r\n" + date("Date", -kHour)));
  EXPECT_TRUE(kept(date("Expires", kHour)));
  EXPECT_FALSE(kept(date("Expires", -kHour)));
  EXPECT_TRUE(kept(date("Date", -kHour) + date("Expires", kHour)));
  EXPECT_FALSE(kept("Cache-Control: max-age=0\r\n" + date("Expires", kHour)));
  EXPECT_FALSE(kept("Expires: 0\r\n"));
  EXPECT_FALSE(kept("Expires: Sat, 31 Feb 2099 00:00:00 GMT\r\n"));
}

TEST(HttpfsTest, ReadsWithoutAnOpener) {
  Objects store;
  store.Add("/files/read.txt", "read");
  HttpFileSystem fs;
  auto handle = fs.OpenFile(store.Url("/files/read.txt"),
                            duckdb::FileFlags::FILE_FLAGS_READ);
  std::string data(4, '\0');
  handle->Read(data.data(), data.size(), 0);
  EXPECT_EQ(data, "read");
  handle->Close();
}

TEST(HttpfsTest, MovesObjectsWithAServerSideCopy) {
  Objects store;
  store.Add("/bucket/dir/from.txt", "moved");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(
    *connection,
    absl::StrCat("CREATE SECRET httpfs_move (TYPE s3, KEY_ID 'k', "
                 "SECRET 's', REGION 'us-east-1', ENDPOINT '",
                 store.Endpoint(), "', URL_STYLE 'path', USE_SSL false)"));
  auto& context = *connection->context;
  context.RunFunctionInTransaction([&] {
    duckdb::FileSystem::GetFileSystem(context).MoveFile(
      "s3://bucket/dir/from.txt", "s3://bucket/dir/to.txt");
  });
  {
    const auto output = Execute(
      *connection, "SELECT content FROM read_text('s3://bucket/dir/to.txt')");
    EXPECT_TRUE(absl::StrContains(output, "moved")) << output;
  }
  Execute(*connection, "DROP SECRET httpfs_move");
  bool copied = false;
  for (const auto& seen : store.Requests()) {
    copied |= seen.method == "PUT" &&
              Has(seen, "x-amz-copy-source: /bucket/dir/from.txt");
  }
  EXPECT_TRUE(copied);
}

TEST(HttpfsTest, StopsAbortingUploadsOnceAnAbortIsLeftUnanswered) {
  std::atomic<bool> refuses = false;
  std::mutex mutex;
  std::set<std::string> aborted;
  Server store{[&](const std::string& head, const std::string&) -> Reply {
    if (head.starts_with("POST ")) {
      return {
        http::test::Ok("<InitiateMultipartUploadResult><UploadId>id"
                       "</UploadId></InitiateMultipartUploadResult>")};
    }
    if (head.starts_with("PUT ")) {
      return {"HTTP/1.1 200 OK\r\nETag: \"part\"\r\nContent-Length: 0\r\n\r\n"};
    }
    EXPECT_TRUE(head.starts_with("DELETE ")) << head;
    {
      std::lock_guard lock{mutex};
      aborted.insert(head.substr(7, head.find('?') - 7));
    }
    if (refuses) {
      return {"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"};
    }
    return {.close = true};
  }};
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection,
          absl::StrCat("CREATE SECRET httpfs_abort (TYPE s3, KEY_ID 'k', "
                       "SECRET 's', REGION 'us-east-1', ENDPOINT '",
                       absl::StripPrefix(store.Url(""), "http://"),
                       "', URL_STYLE 'path', USE_SSL false)"));
  auto& context = *connection->context;
  const auto abort_uploads = [&] {
    context.RunFunctionInTransaction([&] {
      std::string data(6 << 20, 'x');
      std::vector<std::unique_ptr<duckdb::FileHandle>> files;
      for (const auto* path :
           {"s3://bucket/a", "s3://bucket/b", "s3://bucket/c"}) {
        files.push_back(duckdb::FileSystem::GetFileSystem(context).OpenFile(
          path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                  duckdb::FileFlags::FILE_FLAGS_FILE_CREATE_NEW));
        files.back()->Write(data.data(), data.size());
      }
      for (auto& file : files) {
        EXPECT_THROW(file->AbortWrite(), std::exception);
      }
    });
    std::lock_guard lock{mutex};
    return std::exchange(aborted, {});
  };
  EXPECT_EQ(abort_uploads(), (std::set<std::string>{"/bucket/a"}));
  refuses = true;
  EXPECT_EQ(abort_uploads(), std::set<std::string>{});
  Execute(*connection, "SELECT 1");
  EXPECT_EQ(abort_uploads(),
            (std::set<std::string>{"/bucket/a", "/bucket/b", "/bucket/c"}));
  Execute(*connection, "DROP SECRET httpfs_abort");
}

TEST(HttpfsTest, ReadsRangesOfAnAzureBlobAtOnce) {
  Objects store;
  const std::string content(1 << 21, 'x');
  store.Add("/devstoreaccount1/bucket/known.bin", content);
  store.together = 2;
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection,
          absl::StrCat("CREATE SECRET httpfs_known (TYPE azure, "
                       "CONNECTION_STRING 'DefaultEndpointsProtocol=http;"
                       "AccountName=devstoreaccount1;AccountKey=a2V5;"
                       "BlobEndpoint=",
                       store.Url("/devstoreaccount1"), ";')"));
  auto& context = *connection->context;
  context.RunFunctionInTransaction([&] {
    duckdb::OpenFileInfo file{"az://bucket/known.bin"};
    file.extended_info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
    auto& listed = *file.extended_info;
    listed.file_size = content.size();
    listed.etag = "\"e1\"";
    listed.last_modified = duckdb::timestamp_t{1704067200000000};
    auto handle = duckdb::FileSystem::GetFileSystem(context).OpenFile(
      file, duckdb::FileFlags::FILE_FLAGS_READ |
              duckdb::FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
    std::vector<char> first(4096);
    std::vector<char> second(4096);
    std::thread other{
      [&] { handle->Read(second.data(), second.size(), 1 << 20); }};
    handle->Read(first.data(), first.size(), 0);
    other.join();
  });
  Execute(*connection, "DROP SECRET httpfs_known");
  EXPECT_EQ(std::ranges::count_if(store.Requests(),
                                  [](const Seen& seen) {
                                    return seen.method == "GET" &&
                                           absl::StrContains(seen.head,
                                                             "\r\nRange: ");
                                  }),
            2);
  EXPECT_FALSE(store.apart);
}

TEST(HttpfsTest, DeletesAzureBlobsThroughTheProxyOfEachSecret) {
  Objects first;
  Objects second;
  auto connection = std::make_unique<duckdb::Connection>();
  CreateAzureSecret(*connection, "httpfs_first", "a2V5", first.Url(""),
                    "az://bucket/first/");
  CreateAzureSecret(*connection, "httpfs_second", "a2V5", second.Url(""),
                    "az://bucket/second/");
  auto& context = *connection->context;
  context.RunFunctionInTransaction([&] {
    duckdb::FileSystem::GetFileSystem(context).RemoveFiles(
      {"az://bucket/first/a.txt", "az://bucket/second/b.txt"});
  });
  Execute(*connection, "DROP SECRET httpfs_first");
  Execute(*connection, "DROP SECRET httpfs_second");
  auto deleted = [](Objects& proxy) {
    std::vector<std::string> targets;
    for (const auto& seen : proxy.Requests()) {
      targets.push_back(absl::StrCat(seen.method, " ", seen.target));
    }
    return targets;
  };
  EXPECT_EQ(deleted(first),
            (std::vector<std::string>{
              "DELETE http://files.invalid/account/bucket/first/a.txt"}));
  EXPECT_EQ(deleted(second),
            (std::vector<std::string>{
              "DELETE http://files.invalid/account/bucket/second/b.txt"}));
}

TEST(HttpfsTest, RetriesAnAzureReadThroughTheProxyOfTheReplacedSecret) {
  Objects fresh;
  fresh.Add("http://files.invalid/account/bucket/data.txt", "fresh");
  auto connection = std::make_unique<duckdb::Connection>();
  auto other = std::make_unique<duckdb::Connection>();
  std::atomic<bool> replaced = false;
  Server stale{[&](const std::string&, const std::string&) {
    if (!replaced.exchange(true)) {
      CreateAzureSecret(*other, "httpfs_replaced", "bmV3", fresh.Url(""),
                        "az://bucket/", "PERSISTENT SECRET");
    }
    return Reply{"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"};
  }};
  CreateAzureSecret(*connection, "httpfs_replaced", "b2xk", stale.Url(""),
                    "az://bucket/", "PERSISTENT SECRET");
  const auto output = Execute(
    *connection, "SELECT content FROM read_text('az://bucket/data.txt')");
  Execute(*connection, "DROP PERSISTENT SECRET httpfs_replaced");
  EXPECT_EQ(output, "fresh\t\n");
}

TEST(HttpfsTest, SendsRequestsThroughTheProxy) {
  Objects proxy;
  proxy.Add("http://files.invalid/data.txt", "proxied");
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection, absl::StrCat("SET http_proxy = '", proxy.Url(""), "'"));
  Execute(*connection, "SET http_proxy_username = 'user'");
  Execute(*connection, "SET http_proxy_password = 'secret'");
  {
    const auto output =
      Execute(*connection,
              "SELECT content FROM read_text('http://files.invalid/data.txt')");
    EXPECT_TRUE(absl::StrContains(output, "proxied")) << output;
  }
  Execute(*connection, "RESET http_proxy");
  Execute(*connection, "RESET http_proxy_username");
  Execute(*connection, "RESET http_proxy_password");
  auto requests = proxy.Requests();
  ASSERT_FALSE(requests.empty());
  for (const auto& seen : requests) {
    EXPECT_EQ(seen.target, "http://files.invalid/data.txt");
    EXPECT_TRUE(Has(seen, "Proxy-Authorization: Basic dXNlcjpzZWNyZXQ="));
  }
}

TEST(HttpfsTest, AssumesRolesThroughTheProxyAndAsksTheContainerDirectly) {
  tests::Environment env;
  tests::Directory home;
  env.Set("AWS_CONFIG_FILE", home.Path("config"));
  env.Set("AWS_SHARED_CREDENTIALS_FILE", home.Path("credentials"));
  env.Set("AWS_EC2_METADATA_DISABLED", "true");
  env.Set("AWS_ACCESS_KEY_ID", "key-env");
  env.Set("AWS_SECRET_ACCESS_KEY", "secret-env");
  env.Set("AWS_ENDPOINT_URL_STS", "http://sts.invalid");
  Objects proxy;
  proxy.Add("http://sts.invalid/", std::string{kAssumedRole});
  proxy.Add("http://files.invalid/bucket/data.txt", "assumed");
  std::atomic<int> asked = 0;
  Server container{[&](const std::string& head, const std::string&) {
    ++asked;
    EXPECT_TRUE(head.starts_with("GET /v2/creds ")) << head;
    return Reply{http::test::Ok(
      R"({"AccessKeyId": "key-container", "SecretAccessKey": "s",
          "Token": "token-container",
          "Expiration": "2099-01-01T00:00:00Z"})")};
  }};
  env.Set("AWS_CONTAINER_CREDENTIALS_FULL_URI", container.Url("/v2/creds"));
  auto connection = std::make_unique<duckdb::Connection>();
  Execute(*connection, absl::StrCat("SET http_proxy = '", proxy.Url(""), "'"));
  const auto assumed =
    Execute(*connection,
            "CREATE SECRET httpfs_assumed (TYPE s3, PROVIDER credential_chain, "
            "CHAIN 'sts', ASSUME_ROLE_ARN 'arn:aws:iam::1:role/proxied', "
            "REGION 'us-east-1', ENDPOINT 'files.invalid', URL_STYLE 'path', "
            "USE_SSL false, SCOPE 's3://bucket')");
  const auto read = Execute(
    *connection, "SELECT content FROM read_text('s3://bucket/data.txt')");
  const auto local = Execute(
    *connection,
    "CREATE SECRET httpfs_container (TYPE s3, PROVIDER credential_chain, "
    "CHAIN 'container', REGION 'us-east-1', SCOPE 's3://other')");
  Execute(*connection, "RESET http_proxy");
  Execute(*connection, "DROP SECRET httpfs_assumed");
  Execute(*connection, "DROP SECRET httpfs_container");
  EXPECT_FALSE(absl::StrContains(assumed, "Error")) << assumed;
  EXPECT_TRUE(absl::StrContains(read, "assumed")) << read;
  EXPECT_FALSE(absl::StrContains(local, "Error")) << local;
  EXPECT_EQ(asked.load(), 1);
  auto requests = proxy.Requests();
  ASSERT_FALSE(requests.empty());
  EXPECT_EQ(requests[0].method, "POST");
  EXPECT_EQ(requests[0].target, "http://sts.invalid/");
  EXPECT_TRUE(absl::StrContains(requests[0].head, "Credential=key-env/"));
  for (size_t i = 1; i != requests.size(); ++i) {
    EXPECT_EQ(requests[i].target, "http://files.invalid/bucket/data.txt");
    EXPECT_TRUE(absl::StrContains(requests[i].head, "Credential=key-assumed/"));
  }
}

TEST(HttpfsTest, AssumesTheRoleOfAnUnvalidatedSecretAtItsFirstUse) {
  tests::Environment env;
  env.Set("AWS_ACCESS_KEY_ID", "key-env");
  env.Set("AWS_SECRET_ACCESS_KEY", "secret-env");
  env.Set("AWS_ENDPOINT_URL_STS", "http://sts.invalid");
  Objects proxy;
  proxy.Add("http://files.invalid/bucket/data.txt", "assumed");
  duckdb::Connection connection;
  Execute(connection, absl::StrCat("SET http_proxy = '", proxy.Url(""), "'"));
  const auto read_as = [&](std::string_view role) {
    const auto before = proxy.Requests().size();
    const auto created = connection.Query(absl::StrCat(
      "CREATE OR REPLACE SECRET httpfs_unvalidated (TYPE s3, "
      "PROVIDER credential_chain, CHAIN 'sts', VALIDATION 'none', "
      "ASSUME_ROLE_ARN 'arn:aws:iam::1:role/",
      role,
      "', REGION 'us-east-1', ENDPOINT 'files.invalid', URL_STYLE 'path', "
      "USE_SSL false, SCOPE 's3://bucket')"));
    EXPECT_FALSE(created->HasError()) << created->GetError();
    EXPECT_EQ(proxy.Requests().size(), before);
    return Execute(connection,
                   "SELECT content FROM read_text('s3://bucket/data.txt')");
  };
  const auto refused = read_as("refused");
  proxy.Add("http://sts.invalid/", std::string{kAssumedRole});
  const auto read = read_as("accepted");
  Execute(connection, "RESET http_proxy");
  Execute(connection, "DROP SECRET httpfs_unvalidated");
  EXPECT_TRUE(absl::StrContains(
    refused, "AssumeRole for arn:aws:iam::1:role/refused failed"))
    << refused;
  EXPECT_EQ(read, "assumed\t\n");
  EXPECT_TRUE(
    absl::StrContains(proxy.Requests().back().head, "Credential=key-assumed/"));
}

}  // namespace
}  // namespace irs::httpfs
