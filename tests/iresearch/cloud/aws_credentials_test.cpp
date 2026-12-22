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

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/time/clock.h>
#include <gtest/gtest.h>
#include <openssl/sha.h>
#include <sys/stat.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <functional>
#include <iresearch/cloud/aws/credentials.hpp>
#include <iresearch/cloud/command.hpp>
#include <iresearch/cloud/json.hpp>
#include <iresearch/cloud/refresh.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cloud/environment.hpp"
#include "network/http_server.hpp"

namespace irs::aws {
namespace {

using cloud::test::Directory;
using cloud::test::Environment;
using http::test::Ok;
using http::test::Reply;
using http::test::Server;

constexpr const char* kVariables[] = {
  "AWS_ACCESS_KEY_ID",
  "AWS_ACCESS_KEY",
  "AWS_SECRET_ACCESS_KEY",
  "AWS_SECRET_KEY",
  "AWS_SESSION_TOKEN",
  "AWS_PROFILE",
  "AWS_DEFAULT_PROFILE",
  "AWS_REGION",
  "AWS_DEFAULT_REGION",
  "AWS_ROLE_ARN",
  "AWS_WEB_IDENTITY_TOKEN_FILE",
  "AWS_ROLE_SESSION_NAME",
  "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
  "AWS_CONTAINER_CREDENTIALS_FULL_URI",
  "AWS_CONTAINER_AUTHORIZATION_TOKEN",
  "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
  "AWS_EC2_METADATA_DISABLED",
  "AWS_EC2_METADATA_SERVICE_ENDPOINT",
  "AWS_ENDPOINT_URL",
  "AWS_ENDPOINT_URL_STS",
  "AWS_ENDPOINT_URL_SSO",
  "AWS_ENDPOINT_URL_SSO_OIDC",
  "AWS_ENDPOINT_URL_S3",
  "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS",
};

class AwsCredentialsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    for (const auto* name : kVariables) {
      env.Unset(name);
    }
    env.Set("HOME", home.Path());
    env.Set("AWS_CONFIG_FILE", home.Path("config"));
    env.Set("AWS_SHARED_CREDENTIALS_FILE", home.Path("credentials"));
    env.Set("AWS_EC2_METADATA_DISABLED", "true");
  }

  static std::optional<Credentials> Fetch(ChainOptions options) {
    Provider provider{std::move(options)};
    auto credentials = provider.Current();
    if (!credentials) {
      return std::nullopt;
    }
    return *credentials;
  }

  Environment env;
  Directory home;
};

std::string Field(std::string_view text, std::string_view name) {
  const auto key = absl::StrCat(name, "=");
  const auto at = text.find(key);
  if (at == std::string_view::npos) {
    return {};
  }
  const auto begin = at + key.size();
  const auto end = text.find_first_of("& \r\n", begin);
  return std::string{text.substr(begin, end - begin)};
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

std::string StsReply(std::string_view action, std::string_view key) {
  return Ok(absl::StrCat(
    "<", action, "Response><", action, "Result><Credentials><AccessKeyId>", key,
    "</AccessKeyId><SecretAccessKey>secret-", key,
    "</SecretAccessKey><SessionToken>token-", key,
    "</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>"
    "</Credentials></",
    action, "Result></", action, "Response>"));
}

std::string Sha1Hex(std::string_view text) {
  uint8_t digest[SHA_DIGEST_LENGTH];
  SHA1(reinterpret_cast<const uint8_t*>(text.data()), text.size(), digest);
  std::string out;
  for (const auto byte : digest) {
    absl::StrAppend(&out, absl::Hex(byte, absl::kZeroPad2));
  }
  return out;
}

TEST_F(AwsCredentialsTest, ReadsTheEnvironmentFirst) {
  env.Set("AWS_ACCESS_KEY_ID", "env-key");
  env.Set("AWS_SECRET_ACCESS_KEY", "env-secret");
  env.Set("AWS_SESSION_TOKEN", "env-token");
  home.Write("credentials",
             "[default]\naws_access_key_id = file\n"
             "aws_secret_access_key = file\n");
  auto credentials = Fetch({});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "env-key");
  EXPECT_EQ(credentials->secret_access_key, "env-secret");
  EXPECT_EQ(credentials->session_token, "env-token");
  EXPECT_FALSE(Fetch({.chain = "config"})->access_key_id == "env-key");
}

TEST_F(AwsCredentialsTest, ReadsProfilesRegionsAndEndpoints) {
  home.Write("credentials",
             "[default]\naws_access_key_id = default-key\n"
             "aws_secret_access_key = default-secret\n"
             "# comment\n[dev]\naws_access_key_id=dev-key\r\n"
             "aws_secret_access_key=dev-secret\r\naws_session_token=dev-tok\n");
  home.Write("config",
             "[default]\nregion = eu-west-1\n"
             "[profile dev]\nregion = us-west-2\nservices = local\n"
             "[services local]\ns3 =\n  endpoint_url = http://minio:9000\n"
             "sts =\n  endpoint_url = http://sts.local\n");
  auto credentials = Fetch({.chain = "config"});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "default-key");
  credentials = Fetch({.chain = "env;config", .profile = "dev"});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "dev-key");
  EXPECT_EQ(credentials->session_token, "dev-tok");
  env.Set("AWS_PROFILE", "dev");
  EXPECT_EQ(Fetch({})->access_key_id, "dev-key");
  EXPECT_EQ(ProfileName(""), "dev");
  EXPECT_EQ(ProfileName("other"), "other");
  EXPECT_EQ(ResolveRegion("dev"), "us-west-2");
  EXPECT_EQ(ResolveRegion("default"), "eu-west-1");
  env.Set("AWS_DEFAULT_REGION", "ap-south-1");
  EXPECT_EQ(ResolveRegion("dev"), "ap-south-1");
  env.Set("AWS_REGION", "ca-central-1");
  EXPECT_EQ(ResolveRegion("dev"), "ca-central-1");
  EXPECT_EQ(EndpointUrl("s3", "dev"), "http://minio:9000");
  EXPECT_EQ(EndpointUrl("sts", "dev"), "http://sts.local");
  env.Set("AWS_ENDPOINT_URL", "http://everything");
  EXPECT_EQ(EndpointUrl("s3", "dev"), "http://everything");
  env.Set("AWS_ENDPOINT_URL_S3", "http://only-s3");
  EXPECT_EQ(EndpointUrl("s3", "dev"), "http://only-s3");
  env.Set("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true");
  EXPECT_EQ(EndpointUrl("s3", "dev"), "");
  EXPECT_FALSE(Fetch({.chain = "config", .profile = "missing"}));
}

TEST_F(AwsCredentialsTest, RunsTheCredentialProcess) {
  home.Write("config",
             "[profile tool]\ncredential_process = echo "
             "'{\"Version\": 1, \"AccessKeyId\": \"proc-key\", "
             "\"SecretAccessKey\": \"proc-secret\", \"SessionToken\": \"t\", "
             "\"Expiration\": \"2099-01-01T00:00:00Z\"}'\n"
             "[profile broken]\ncredential_process = echo nope >&2; exit 3\n");
  auto credentials = Fetch({.chain = "process", .profile = "tool"});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "proc-key");
  EXPECT_EQ(credentials->session_token, "t");
  EXPECT_EQ(credentials->expiration, 4070908800);
  EXPECT_EQ(Fetch({.profile = "tool"})->access_key_id, "proc-key");
  try {
    Fetch({.chain = "process", .profile = "broken"});
    FAIL();
  } catch (const duckdb::IOException& error) {
    EXPECT_TRUE(absl::StrContains(error.what(), "nope")) << error.what();
  }
}

TEST(CommandTest, StopsAHelperAtItsDeadlineAndDrainsBothOutputs) {
  const auto started = std::chrono::steady_clock::now();
  const auto slow = cloud::RunCommand("echo partial; exec sleep 30",
                                      std::chrono::milliseconds{300});
  EXPECT_EQ(slow.status, -1);
  EXPECT_EQ(slow.out, "partial\n");
  EXPECT_EQ(slow.err, "timed out after 300 ms");
  EXPECT_LT(std::chrono::steady_clock::now() - started,
            std::chrono::seconds{10});
  const auto loud = cloud::RunCommand(
    "head -c 300000 /dev/zero | tr '\\0' e >&2; "
    "head -c 300000 /dev/zero | tr '\\0' o; exit 4",
    std::chrono::seconds{60});
  EXPECT_EQ(loud.status, 4);
  EXPECT_EQ(loud.out, std::string(300000, 'o'));
  EXPECT_EQ(loud.err, std::string(300000, 'e'));
}

TEST_F(AwsCredentialsTest, RefreshesExpiringIcebergSigV4Secrets) {
  const auto count = home.Path("count");
  home.Write(
    "credentials.sh",
    absl::StrCat("n=$(( $(cat ", count, " 2>/dev/null || echo 0) + 1 ))\n",
                 "echo $n > ", count, "\n",
                 "printf '{\"Version\": 1, \"AccessKeyId\": "
                 "\"iceberg-%s\", \"SecretAccessKey\": \"secret\", "
                 "\"Expiration\": \"%s\"}' \"$n\" "
                 "\"$(date -u -d '+60 seconds' +%Y-%m-%dT%H:%M:%SZ)\"\n"));
  home.Write("config",
             absl::StrCat("[profile iceberg-sigv4]\ncredential_process = sh ",
                          home.Path("credentials.sh"), "\n"));
  std::mutex mutex;
  std::vector<std::string> keys;
  Server server{[&](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.starts_with("GET /v1/config?warehouse=warehouse "))
      << head;
    const auto authorization = Header(head, "Authorization");
    const auto begin = authorization.find("Credential=");
    if (begin != std::string::npos) {
      std::lock_guard lock{mutex};
      keys.push_back(authorization.substr(
        begin + 11, authorization.find('/', begin) - begin - 11));
    }
    return Reply{Ok(R"({"defaults": {}, "overrides": {}})")};
  }};
  auto connection = Runtime::Get().CreateConnection();
  auto run = [&](const std::string& sql) {
    auto result = connection->Query(sql);
    return result->HasError() ? result->GetError() : std::string{};
  };
  EXPECT_EQ(run("CREATE SECRET iceberg_sigv4 (TYPE s3, PROVIDER "
                "credential_chain, CHAIN 'process', PROFILE 'iceberg-sigv4', "
                "REGION 'us-east-1')"),
            "");
  EXPECT_EQ(
    run(absl::StrCat("ATTACH 'warehouse' AS iceberg_sigv4 (TYPE ICEBERG, URI '",
                     server.Url(""),
                     "', AUTHORIZATION_TYPE 'sigv4', SIGV4_SERVICE 'custom', "
                     "SIGV4_REGION 'us-east-1', SECRET 'iceberg_sigv4', "
                     "ACCESS_DELEGATION_MODE 'none')")),
    "");
  EXPECT_EQ(run("DETACH iceberg_sigv4"), "");
  EXPECT_EQ(run("DROP SECRET iceberg_sigv4"), "");
  std::lock_guard lock{mutex};
  EXPECT_EQ(keys, std::vector<std::string>{"iceberg-2"});
}

TEST_F(AwsCredentialsTest, AsksTheContainerEndpoint) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string&) {
    ++calls;
    EXPECT_EQ(Header(head, "Authorization"), "container-token");
    return Reply{Ok(R"({"AccessKeyId": "ecs-key", "SecretAccessKey": "s",
                        "Token": "ecs-token",
                        "Expiration": "2099-01-01T00:00:00Z"})")};
  }};
  try {
    Fetch({.chain = "container"});
    FAIL();
  } catch (const duckdb::InvalidConfigurationException& error) {
    EXPECT_TRUE(absl::StrContains(error.what(), "AWS_CONTAINER_CREDENTIALS"));
  }
  env.Set("AWS_CONTAINER_CREDENTIALS_FULL_URI", server.Url("/v2/creds"));
  env.Set("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
          home.Write("token", "container-token\n"));
  auto credentials = Fetch({});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "ecs-key");
  EXPECT_EQ(credentials->session_token, "ecs-token");
  EXPECT_EQ(Fetch({.chain = "container"})->access_key_id, "ecs-key");
  EXPECT_EQ(calls.load(), 2);
}

TEST_F(AwsCredentialsTest, AsksTheInstanceMetadataServiceWithASessionToken) {
  std::atomic<bool> tokens = true;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("PUT /latest/api/token ")) {
      EXPECT_EQ(Header(head, "X-aws-ec2-metadata-token-ttl-seconds"), "21600");
      return tokens
               ? Reply{Ok("imds-session")}
               : Reply{"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"};
    }
    EXPECT_EQ(Header(head, "X-aws-ec2-metadata-token"),
              tokens ? "imds-session" : "");
    if (head.starts_with("GET /latest/meta-data/iam/security-credentials/ ")) {
      return Reply{Ok("instance-role\n")};
    }
    if (head.starts_with(
          "GET /latest/meta-data/iam/security-credentials/instance-role ")) {
      return Reply{Ok(R"({"Code": "Success", "AccessKeyId": "imds-key",
                          "SecretAccessKey": "s", "Token": "t",
                          "Expiration": "2099-01-01T00:00:00Z"})")};
    }
    return Reply{"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"};
  }};
  EXPECT_FALSE(Fetch({}));
  env.Unset("AWS_EC2_METADATA_DISABLED");
  env.Set("AWS_EC2_METADATA_SERVICE_ENDPOINT", server.Url("/"));
  auto credentials = Fetch({});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "imds-key");
  tokens = false;
  EXPECT_EQ(Fetch({.chain = "instance"})->access_key_id, "imds-key");
}

TEST_F(AwsCredentialsTest, ChainsAssumedRoles) {
  std::mutex mutex;
  std::vector<std::string> requests;
  Server sts{[&](const std::string& head, const std::string& body) {
    EXPECT_TRUE(head.starts_with("POST / ")) << head;
    const auto role = Field(body, "RoleArn");
    const auto name = role.substr(role.rfind("%2F") + 3);
    {
      std::lock_guard lock{mutex};
      requests.push_back(
        absl::StrCat(name, " by ", Header(head, "Authorization").substr(28, 9),
                     " ext=", Field(body, "ExternalId"), " session=",
                     Field(body, "RoleSessionName").starts_with("serenedb-")
                       ? std::string{"random"}
                       : Field(body, "RoleSessionName"),
                     " duration=", Field(body, "DurationSeconds")));
    }
    return Reply{StsReply("AssumeRole", absl::StrCat("key-", name))};
  }};
  env.Set("AWS_ENDPOINT_URL_STS", sts.Url(""));
  home.Write("credentials",
             "[base]\naws_access_key_id = key-base\n"
             "aws_secret_access_key = secret-base\n");
  home.Write("config",
             "[profile mid]\nrole_arn = arn:aws:iam::1:role/mid\n"
             "source_profile = base\nrole_session_name = middle\n"
             "[profile top]\nrole_arn = arn:aws:iam::1:role/top\n"
             "source_profile = mid\nexternal_id = outer\n"
             "duration_seconds = 900\n"
             "[profile loop]\nrole_arn = arn:aws:iam::1:role/loop\n"
             "source_profile = loop2\n"
             "[profile loop2]\nrole_arn = arn:aws:iam::1:role/loop2\n"
             "source_profile = loop\n");
  auto credentials = Fetch({.chain = "config", .profile = "top"});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "key-top");
  EXPECT_EQ(credentials->session_token, "token-key-top");
  EXPECT_EQ(credentials->expiration, 4070908800);
  ASSERT_EQ(requests.size(), 2);
  EXPECT_EQ(requests[0], "mid by key-base/ ext= session=middle duration=");
  EXPECT_EQ(requests[1],
            "top by key-mid/2 ext=outer session=random duration=900")
    << requests[1];
  try {
    Fetch({.chain = "config", .profile = "loop"});
    FAIL();
  } catch (const duckdb::IOException& error) {
    EXPECT_TRUE(absl::StrContains(error.what(), "too many roles"));
  }
  try {
    Fetch({.chain = "config",
           .profile = "mid",
           .assume_role_arn = "arn:aws:iam::1:role/other"});
    FAIL();
  } catch (const duckdb::InvalidInputException& error) {
    EXPECT_TRUE(absl::StrContains(error.what(), "Ambiguous role arn"));
  }
  env.Set("AWS_ACCESS_KEY_ID", "key-env");
  env.Set("AWS_SECRET_ACCESS_KEY", "secret-env");
  const auto cached = DefaultProvider().Current();
  DefaultProvider().Refresh(cached.get());
  requests.clear();
  credentials = Fetch({.chain = "sts",
                       .assume_role_arn = "arn:aws:iam::1:role/direct",
                       .external_id = "x"});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "key-direct");
  ASSERT_EQ(requests.size(), 1);
  EXPECT_TRUE(requests[0].starts_with("direct by key-env/")) << requests[0];
  EXPECT_THROW(Fetch({.chain = "sts"}), duckdb::InvalidConfigurationException);
  EXPECT_THROW(Fetch({.chain = "env;nonsense"}), duckdb::InvalidInputException);
  EXPECT_EQ(Fetch({.chain = " env ; config "})->access_key_id, "key-env");
}

TEST_F(AwsCredentialsTest, ExchangesAWebIdentityToken) {
  Server sts{[&](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.starts_with("GET /?Action=AssumeRoleWithWebIdentity&"))
      << head;
    EXPECT_EQ(Field(head, "WebIdentityToken"), "jwt-value");
    EXPECT_EQ(Field(head, "RoleSessionName"), "pod");
    EXPECT_EQ(Header(head, "Authorization"), "");
    return Reply{StsReply("AssumeRoleWithWebIdentity", "web-key")};
  }};
  env.Set("AWS_ENDPOINT_URL_STS", sts.Url(""));
  env.Set("AWS_ROLE_ARN", "arn:aws:iam::1:role/pod");
  env.Set("AWS_WEB_IDENTITY_TOKEN_FILE", home.Write("jwt", "jwt-value\n"));
  env.Set("AWS_ROLE_SESSION_NAME", "pod");
  auto credentials = Fetch({});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "web-key");
  EXPECT_EQ(Fetch({.chain = "web_identity"})->access_key_id, "web-key");
  home.Write("config",
             "[profile federated]\nrole_arn = arn:aws:iam::1:role/f\n"
             "web_identity_token_file = " +
               home.Path("jwt") + "\nrole_session_name = pod\n");
  env.Unset("AWS_ROLE_ARN");
  env.Unset("AWS_WEB_IDENTITY_TOKEN_FILE");
  EXPECT_EQ(Fetch({.chain = "config", .profile = "federated"})->access_key_id,
            "web-key");
}

class AwsSsoTest : public AwsCredentialsTest {
 protected:
  void SetUp() override {
    AwsCredentialsTest::SetUp();
    env.Set("AWS_ENDPOINT_URL_SSO_OIDC", oidc.Url(""));
    env.Set("AWS_ENDPOINT_URL_SSO", portal.Url(""));
    home.Write(
      "config",
      "[profile sso]\nsso_session = corp\nsso_account_id = 123456789012\n"
      "sso_role_name = Reader\n"
      "[sso-session corp]\nsso_start_url = https://corp.awsapps.com/start\n"
      "sso_region = us-east-1\n");
    WriteStaleToken();
  }

  void WriteStaleToken() {
    cache = home.Write(
      absl::StrCat(".aws/sso/cache/", Sha1Hex("corp"), ".json"),
      R"({"startUrl": "https://corp.awsapps.com/start", "region": "us-east-1",
          "accessToken": "stale", "expiresAt": "2000-01-01T00:00:00Z",
          "clientId": "client", "clientSecret": "client-secret",
          "refreshToken": "old-refresh"})");
    ::chmod(cache.c_str(), 0600);
  }

  static std::string AccessToken(int refresh) {
    return absl::StrCat("fresh-access", std::string(refresh - 1, '+'));
  }

  std::string SavedToken() const {
    const auto text = cloud::ReadFile(cache);
    auto saved = cloud::Json::Parse(text.value_or(""));
    if (!saved) {
      return absl::StrCat("not a token: ", text.value_or("no file"));
    }
    EXPECT_EQ(saved->Text("refreshToken"), "new-refresh");
    EXPECT_EQ(saved->Text("clientId"), "client");
    EXPECT_EQ(saved->Text("clientSecret"), "client-secret");
    EXPECT_GT(cloud::ParseTime(saved->Text("expiresAt")).value_or(0),
              cloud::UnixNow());
    const auto status = std::filesystem::status(cache);
    EXPECT_EQ(absl::StrFormat("%o", static_cast<int>(status.permissions())),
              "600");
    EXPECT_EQ(std::distance(
                std::filesystem::directory_iterator{
                  std::filesystem::path{cache}.parent_path()},
                std::filesystem::directory_iterator{}),
              1);
    return std::string{saved->Text("accessToken")};
  }

  std::string cache;
  std::atomic<int> refreshes = 0;
  std::function<void()> refreshing = [] {};
  Server oidc{[this](const std::string& head, const std::string& body) {
    EXPECT_TRUE(head.starts_with("POST /token ")) << head;
    auto request = cloud::Json::Parse(body);
    EXPECT_TRUE(request) << body;
    if (request) {
      EXPECT_EQ(request->Text("refreshToken"), "old-refresh");
      EXPECT_EQ(request->Text("grantType"), "refresh_token");
      EXPECT_EQ(request->Text("clientId"), "client");
      EXPECT_EQ(request->Text("clientSecret"), "client-secret");
    }
    const auto token = AccessToken(++refreshes);
    refreshing();
    return Reply{Ok(absl::StrCat("{\"accessToken\": \"", token,
                                 "\", \"expiresIn\": 3600, "
                                 "\"refreshToken\": \"new-refresh\"}"))};
  }};
  Server portal{[](const std::string& head, const std::string&) {
    EXPECT_TRUE(
      head.starts_with("GET /federation/credentials?account_id=123456789012&"
                       "role_name=Reader "))
      << head;
    EXPECT_TRUE(
      Header(head, "x-amz-sso_bearer_token").starts_with("fresh-access"))
      << head;
    return Reply{Ok(R"({"roleCredentials": {"accessKeyId": "sso-key",
                        "secretAccessKey": "s", "sessionToken": "t",
                        "expiration": 4070908800000}})")};
  }};
};

TEST_F(AwsSsoTest, RefreshesTheTokenAndGetsRoleCredentials) {
  auto credentials = Fetch({.chain = "sso", .profile = "sso"});
  ASSERT_TRUE(credentials);
  EXPECT_EQ(credentials->access_key_id, "sso-key");
  EXPECT_EQ(credentials->expiration, 4070908800);
  EXPECT_EQ(SavedToken(), "fresh-access");
  EXPECT_EQ(Fetch({.profile = "sso"})->access_key_id, "sso-key");
  EXPECT_EQ(refreshes.load(), 1);
}

TEST_F(AwsSsoTest, UsesTheFreshTokenWhenItCannotBeSaved) {
  const auto directory = std::filesystem::path{cache}.parent_path();
  refreshing = [&] { std::filesystem::remove_all(directory); };
  EXPECT_EQ(Fetch({.profile = "sso"})->access_key_id, "sso-key");
  EXPECT_FALSE(std::filesystem::exists(directory));
}

TEST_F(AwsSsoTest, SavesOneWholeTokenOfTwoRefreshesAtOnce) {
  std::barrier both{2};
  refreshing = [&] { both.arrive_and_wait(); };
  const auto fetch = [&] {
    EXPECT_EQ(Fetch({.profile = "sso"})->access_key_id, "sso-key");
  };
  for (int round = 0; round != 20; ++round) {
    WriteStaleToken();
    std::thread other{fetch};
    fetch();
    other.join();
    const auto saved = SavedToken();
    EXPECT_TRUE(saved == AccessToken(refreshes) ||
                saved == AccessToken(refreshes - 1))
      << saved;
  }
  EXPECT_EQ(refreshes.load(), 40);
}

TEST_F(AwsCredentialsTest, SendsStsAndSsoThroughTheProxyAndMetadataDirectly) {
  std::mutex mutex;
  std::vector<std::string> proxied;
  Server proxy{[&](const std::string& head, const std::string&) {
    const auto line = head.substr(0, head.find(" HTTP/1.1\r\n"));
    {
      std::lock_guard lock{mutex};
      proxied.push_back(line.substr(0, line.find('?')));
    }
    if (line.starts_with("POST http://sts.invalid/")) {
      return Reply{StsReply("AssumeRole", "key-assumed")};
    }
    if (line.starts_with("GET http://sts.invalid/")) {
      return Reply{StsReply("AssumeRoleWithWebIdentity", "key-web")};
    }
    if (line.starts_with("POST http://oidc.invalid/token")) {
      return Reply{Ok(R"({"accessToken": "fresh", "expiresIn": 3600})")};
    }
    return Reply{Ok(R"({"roleCredentials": {"accessKeyId": "sso-key",
                        "secretAccessKey": "s", "sessionToken": "t",
                        "expiration": 4070908800000}})")};
  }};
  std::atomic<int> local = 0;
  Server metadata{[&](const std::string& head, const std::string&) {
    ++local;
    if (head.starts_with("PUT /latest/api/token ")) {
      return Reply{Ok("imds-session")};
    }
    if (head.starts_with("GET /latest/meta-data/iam/security-credentials/ ")) {
      return Reply{Ok("instance-role\n")};
    }
    EXPECT_TRUE(head.starts_with("GET /latest/") ||
                head.starts_with("GET /v2/creds "))
      << head;
    return Reply{Ok(R"({"AccessKeyId": "local-key", "SecretAccessKey": "s",
                        "Token": "t", "Expiration": "2099-01-01T00:00:00Z"})")};
  }};
  const http::Proxy through{.host = "127.0.0.1", .port = proxy.Port()};
  env.Set("AWS_ENDPOINT_URL_STS", "http://sts.invalid");
  env.Set("AWS_ENDPOINT_URL_SSO_OIDC", "http://oidc.invalid");
  env.Set("AWS_ENDPOINT_URL_SSO", "http://portal.invalid");
  env.Set("AWS_ACCESS_KEY_ID", "key-env");
  env.Set("AWS_SECRET_ACCESS_KEY", "secret-env");
  EXPECT_EQ(Fetch({.chain = "sts",
                   .assume_role_arn = "arn:aws:iam::1:role/r",
                   .proxy = through})
              ->access_key_id,
            "key-assumed");
  env.Set("AWS_ROLE_ARN", "arn:aws:iam::1:role/web");
  env.Set("AWS_WEB_IDENTITY_TOKEN_FILE", home.Write("web", "jwt"));
  EXPECT_EQ(Fetch({.chain = "web_identity", .proxy = through})->access_key_id,
            "key-web");
  home.Write("config",
             "[profile sso]\nsso_session = corp\nsso_account_id = 1\n"
             "sso_role_name = Reader\n"
             "[sso-session corp]\nsso_start_url = https://corp/start\n"
             "sso_region = us-east-1\n");
  home.Write(absl::StrCat(".aws/sso/cache/", Sha1Hex("corp"), ".json"),
             R"({"accessToken": "stale", "expiresAt": "2000-01-01T00:00:00Z",
                 "clientId": "c", "clientSecret": "s",
                 "refreshToken": "r"})");
  EXPECT_EQ(
    Fetch({.chain = "sso", .profile = "sso", .proxy = through})->access_key_id,
    "sso-key");
  env.Set("AWS_CONTAINER_CREDENTIALS_FULL_URI", metadata.Url("/v2/creds"));
  EXPECT_EQ(Fetch({.chain = "container", .proxy = through})->access_key_id,
            "local-key");
  env.Unset("AWS_EC2_METADATA_DISABLED");
  env.Set("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata.Url("/"));
  EXPECT_EQ(Fetch({.chain = "instance", .proxy = through})->access_key_id,
            "local-key");
  EXPECT_EQ(local.load(), 4);
  std::lock_guard lock{mutex};
  EXPECT_EQ(proxied, (std::vector<std::string>{
                       "POST http://sts.invalid/", "GET http://sts.invalid/",
                       "POST http://oidc.invalid/token",
                       "GET http://portal.invalid/federation/credentials"}));
}

struct Counter final : cloud::Refreshing<Credentials> {
  std::optional<Credentials> Fetch() final {
    ++fetches;
    if (fail) {
      throw duckdb::IOException("down");
    }
    if (empty) {
      return std::nullopt;
    }
    return Credentials{.access_key_id = absl::StrCat("key-", fetches.load()),
                       .secret_access_key = "s",
                       .expiration = cloud::UnixNow() + lifetime};
  }

  std::atomic<int> fetches = 0;
  int64_t lifetime = 3600;
  bool fail = false;
  bool empty = false;
};

TEST(RefreshingTest, CachesRefreshesEarlyAndBacksOff) {
  Counter source;
  auto first = source.Current();
  ASSERT_TRUE(first);
  EXPECT_EQ(source.Current(), first);
  EXPECT_EQ(source.fetches.load(), 1);
  auto forced = source.Refresh(first.get());
  EXPECT_NE(forced, first);
  EXPECT_EQ(source.Refresh(first.get()), forced);
  EXPECT_EQ(source.fetches.load(), 2);

  source.lifetime = cloud::kRefreshBefore / 2;
  auto expiring = source.Refresh(forced.get());
  EXPECT_NE(source.Current(), expiring);
  EXPECT_EQ(source.fetches.load(), 4);

  source.fail = true;
  auto kept = source.Current();
  ASSERT_TRUE(kept);
  EXPECT_EQ(source.fetches.load(), 5);
  EXPECT_EQ(source.Current(), kept);
  EXPECT_EQ(source.Refresh(kept.get()), kept);
  EXPECT_EQ(source.fetches.load(), 5);

  Counter failing;
  failing.fail = true;
  EXPECT_THROW(failing.Current(), duckdb::IOException);
  EXPECT_THROW(failing.Current(), duckdb::IOException);
  EXPECT_EQ(failing.fetches.load(), 1);

  Counter absent;
  absent.empty = true;
  EXPECT_FALSE(absent.Current());
  EXPECT_FALSE(absent.Current());
  EXPECT_EQ(absent.fetches.load(), 1);
}

}  // namespace
}  // namespace irs::aws
