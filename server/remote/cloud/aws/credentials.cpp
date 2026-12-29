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

#include "server/remote/cloud/aws/credentials.hpp"

#include <absl/base/no_destructor.h>
#include <absl/random/random.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/object.hpp"
#include "iresearch/utils/system/read_file.hpp"
#include "server/network/http/client.hpp"
#include "server/remote/cloud/command.hpp"
#include "server/remote/cloud/token.hpp"
#include "server/remote/cloud/xml_reader.hpp"

namespace irs::aws {
namespace {

using Section = containers::FlatHashMap<std::string, std::string>;
using Sections = containers::FlatHashMap<std::string, Section>;

constexpr auto kTimeout = std::chrono::seconds{10};
constexpr auto kProbeTimeout = std::chrono::seconds{1};
constexpr uint32_t kMaxRoleDepth = 10;

[[noreturn]] void Fail(std::string_view message,
                       int code = ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG(message));
}

std::string Trim(std::string_view text) {
  return std::string{absl::StripAsciiWhitespace(text)};
}

using cloud::FormEncode;

Sections ParseIni(std::string_view text, bool config) {
  Sections result;
  Section* current = nullptr;
  std::string parent;
  for (std::string_view line : absl::StrSplit(text, '\n')) {
    if (!line.empty() && line.back() == '\r') {
      line.remove_suffix(1);
    }
    const bool nested = !line.empty() && (line[0] == ' ' || line[0] == '\t');
    const auto stripped = absl::StripAsciiWhitespace(line);
    if (stripped.empty() || stripped[0] == '#' || stripped[0] == ';') {
      continue;
    }
    if (stripped.front() == '[' && stripped.back() == ']') {
      auto name = Trim(stripped.substr(1, stripped.size() - 2));
      if (config && absl::StartsWith(name, "profile ")) {
        name = Trim(std::string_view{name}.substr(8));
      }
      current = &result[name];
      parent.clear();
      continue;
    }
    const auto equals = stripped.find('=');
    if (!current || equals == std::string_view::npos) {
      continue;
    }
    auto key = absl::AsciiStrToLower(Trim(stripped.substr(0, equals)));
    auto value = Trim(stripped.substr(equals + 1));
    if (nested && !parent.empty()) {
      (*current)[absl::StrCat(parent, ".", key)] = std::move(value);
      continue;
    }
    parent = value.empty() ? key : std::string{};
    (*current)[std::move(key)] = std::move(value);
  }
  return result;
}

class Files {
 public:
  Files() {
    auto config = cloud::Env("AWS_CONFIG_FILE");
    if (config.empty()) {
      config = cloud::HomePath(".aws/config");
    }
    auto credentials = cloud::Env("AWS_SHARED_CREDENTIALS_FILE");
    if (credentials.empty()) {
      credentials = cloud::HomePath(".aws/credentials");
    }
    if (auto text = ReadFile(config)) {
      _config = ParseIni(*text, true);
    }
    if (auto text = ReadFile(credentials)) {
      _credentials = ParseIni(*text, false);
    }
  }

  bool Has(std::string_view profile) const {
    return _config.contains(profile) || _credentials.contains(profile);
  }

  std::string_view Get(std::string_view profile, std::string_view key) const {
    for (const auto* file : {&_credentials, &_config}) {
      auto section = file->find(profile);
      if (section == file->end()) {
        continue;
      }
      auto value = section->second.find(key);
      if (value != section->second.end() && !value->second.empty()) {
        return value->second;
      }
    }
    return {};
  }

  const Section* Find(std::string_view section) const {
    auto it = _config.find(section);
    return it == _config.end() ? nullptr : &it->second;
  }

 private:
  Sections _config;
  Sections _credentials;
};

http::Response Send(const http::Proxy& proxy, http::Method method,
                    std::string_view url, std::span<const http::Header> headers,
                    std::string_view body, std::chrono::milliseconds timeout) {
  http::Options options;
  options.timeout = timeout;
  options.connect_timeout =
    std::min<std::chrono::milliseconds>(timeout, std::chrono::seconds{2});
  options.retries = 0;
  options.proxy = proxy;
  const std::span<const char> piece{body};
  std::span<const std::span<const char>> pieces;
  if (!body.empty()) {
    pieces = {&piece, 1};
  }
  return http::Fetch(
    {.method = method, .url = url, .headers = headers, .body = pieces},
    options);
}

http::Response SendLocal(http::Method method, std::string_view url,
                         std::span<const http::Header> headers,
                         std::chrono::milliseconds timeout) {
  return Send({}, method, url, headers, {}, timeout);
}

std::string Describe(const http::Response& response) {
  if (response.status == 0) {
    return response.error;
  }
  return absl::StrCat("HTTP ", response.status, " ",
                      response.body.substr(0, 300));
}

std::string Refused(http::Method method, std::string_view url,
                    const http::Response& response) {
  return absl::StrCat(
    http::MethodName(method), " ", url.substr(0, url.find('?')), ": ",
    response.status == 0 ? response.error
                         : absl::StrCat("HTTP ", response.status));
}

std::string SessionName(std::string_view requested) {
  if (!requested.empty()) {
    return std::string{requested};
  }
  absl::BitGen random;
  return absl::StrFormat("serenedb-%016x", absl::Uniform<uint64_t>(random));
}

std::string StsEndpoint(std::string_view region, std::string_view profile) {
  auto endpoint = EndpointUrl("sts", profile);
  if (!endpoint.empty()) {
    return endpoint;
  }
  if (region.empty()) {
    return "https://sts.amazonaws.com";
  }
  return absl::StrCat("https://sts.", region, ".amazonaws.com",
                      absl::StartsWith(region, "cn-") ? ".cn" : "");
}

Credentials Require(std::optional<Credentials> credentials,
                    std::string_view source) {
  if (!credentials) {
    Fail(absl::StrCat("The AWS credentials from ", source,
                      " lack AccessKeyId or SecretAccessKey"));
  }
  return std::move(*credentials);
}

Credentials Container() {
  auto url = cloud::Env("AWS_CONTAINER_CREDENTIALS_FULL_URI");
  if (url.empty()) {
    url = absl::StrCat("http://169.254.170.2",
                       cloud::Env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"));
  }
  auto authorization = cloud::Env("AWS_CONTAINER_AUTHORIZATION_TOKEN");
  if (auto file = cloud::Env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE");
      !file.empty()) {
    auto token = ReadFile(file);
    if (!token) {
      THROW_SQL_ERROR(ERR_CODE(pg::ErrcodeForFileAccess(errno)),
                      ERR_MSG("Could not read the AWS token file \"", file,
                              "\": ", strerror(errno)));
    }
    authorization = Trim(*token);
  }
  std::vector<http::Header> headers;
  if (!authorization.empty()) {
    headers.push_back({"Authorization", authorization});
  }
  auto response = SendLocal(http::Method::Get, url, headers, kTimeout);
  if (response.status != 200) {
    Fail(absl::StrCat("Could not get AWS container credentials: ",
                      Refused(http::Method::Get, url, response)),
         cloud::ErrcodeForRefusal(response));
  }
  return Require(ParseCredentialsJson(response.body), url);
}

std::optional<Credentials> Instance() {
  if (absl::EqualsIgnoreCase(cloud::Env("AWS_EC2_METADATA_DISABLED"), "true")) {
    return std::nullopt;
  }
  auto host = cloud::Env("AWS_EC2_METADATA_SERVICE_ENDPOINT");
  if (host.empty()) {
    host = "http://169.254.169.254";
  }
  while (!host.empty() && host.back() == '/') {
    host.pop_back();
  }
  const http::Header ttl[] = {
    {"X-aws-ec2-metadata-token-ttl-seconds", "21600"}};
  auto token =
    SendLocal(http::Method::Put, absl::StrCat(host, "/latest/api/token"), ttl,
              kProbeTimeout);
  std::vector<http::Header> headers;
  if (token.status == 200) {
    headers.push_back({"X-aws-ec2-metadata-token", token.body});
  } else if (token.status == 0) {
    return std::nullopt;
  } else if ((token.status != 403 && token.status != 404 &&
              token.status != 405) ||
             absl::EqualsIgnoreCase(cloud::Env("AWS_EC2_METADATA_V1_DISABLED"),
                                    "true")) {
    Fail(absl::StrCat("Could not get an EC2 instance metadata token: ",
                      Refused(http::Method::Put,
                              absl::StrCat(host, "/latest/api/token"), token)));
  }
  const auto roles_url =
    absl::StrCat(host, "/latest/meta-data/iam/security-credentials/");
  auto roles = SendLocal(http::Method::Get, roles_url, headers, kTimeout);
  if (roles.status != 200) {
    Fail(absl::StrCat("Could not list the EC2 instance's IAM roles: ",
                      Refused(http::Method::Get, roles_url, roles)),
         cloud::ErrcodeForRefusal(roles));
  }
  auto role =
    Trim(std::string_view{roles.body}.substr(0, roles.body.find('\n')));
  if (role.empty()) {
    Fail("The EC2 instance has no IAM role");
  }
  auto credentials =
    SendLocal(http::Method::Get, roles_url + role, headers, kTimeout);
  if (credentials.status != 200) {
    Fail(
      absl::StrCat("Could not get the EC2 instance's AWS credentials: ",
                   Refused(http::Method::Get, roles_url + role, credentials)),
      cloud::ErrcodeForRefusal(credentials));
  }
  return Require(ParseCredentialsJson(credentials.body), roles_url);
}

Credentials WebIdentity(std::string_view role_arn, std::string_view token_file,
                        std::string_view session_name, std::string_view region,
                        std::string_view profile, const http::Proxy& proxy) {
  auto token = ReadFile(std::string{token_file});
  if (!token) {
    THROW_SQL_ERROR(ERR_CODE(pg::ErrcodeForFileAccess(errno)),
                    ERR_MSG("Could not read the AWS web identity token file \"",
                            token_file, "\": ", strerror(errno)));
  }
  const auto endpoint = StsEndpoint(region, profile);
  const auto url = absl::StrCat(
    endpoint, "/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn=",
    FormEncode(role_arn),
    "&RoleSessionName=", FormEncode(SessionName(session_name)),
    "&WebIdentityToken=", FormEncode(Trim(*token)));
  auto response = Send(proxy, http::Method::Get, url, {}, {}, kTimeout);
  if (response.status != 200) {
    Fail(absl::StrCat("AssumeRoleWithWebIdentity for ", role_arn,
                      " failed: ", Describe(response)),
         cloud::ErrcodeForRefusal(response));
  }
  return Require(ParseAssumeRoleXml(response.body), endpoint);
}

Credentials AssumeRole(const Credentials& source, std::string_view role_arn,
                       std::string_view external_id,
                       std::string_view session_name, std::string_view duration,
                       std::string_view region, std::string_view profile,
                       const http::Proxy& proxy) {
  const auto endpoint = StsEndpoint(region, profile);
  auto body = absl::StrCat(
    "Action=AssumeRole&Version=2011-06-15&RoleArn=", FormEncode(role_arn),
    "&RoleSessionName=", FormEncode(SessionName(session_name)));
  if (!external_id.empty()) {
    absl::StrAppend(&body, "&ExternalId=", FormEncode(external_id));
  }
  if (!duration.empty()) {
    absl::StrAppend(&body, "&DurationSeconds=", FormEncode(duration));
  }
  const auto scheme = endpoint.find("://");
  const auto host_begin = scheme == std::string::npos ? 0 : scheme + 3;
  auto host = std::string_view{endpoint}.substr(host_begin);
  const auto path_begin = host.find('/');
  auto path = path_begin == std::string_view::npos ? std::string_view{"/"}
                                                   : host.substr(path_begin);
  host = host.substr(0, path_begin);
  const std::span<const char> piece{body};
  const auto digits = PayloadHash({&piece, 1});
  const std::string_view hash{digits};
  const http::Header signed_headers[] = {
    {"content-type", "application/x-www-form-urlencoded; charset=utf-8"}};
  const auto signature =
    Sign(source,
         {.method = "POST",
          .host = host,
          .path = path,
          .headers = signed_headers,
          .payload_hash = hash,
          .region = region.empty() ? std::string_view{"us-east-1"} : region,
          .service = "sts"},
         absl::Now(), nullptr);
  std::vector<http::Header> headers{
    {"Host", host},
    {"Content-Type", "application/x-www-form-urlencoded; charset=utf-8"},
    {"x-amz-date", signature.Datetime()},
    {"x-amz-content-sha256", hash},
    {"Authorization", signature.authorization}};
  if (!source.session_token.empty()) {
    headers.push_back({"x-amz-security-token", source.session_token});
  }
  auto url = std::string{endpoint};
  if (path_begin == std::string_view::npos) {
    url += '/';
  }
  auto response = Send(proxy, http::Method::Post, url, headers, body, kTimeout);
  if (response.status != 200) {
    Fail(absl::StrCat("AssumeRole for ", role_arn,
                      " failed: ", Describe(response)),
         cloud::ErrcodeForRefusal(response));
  }
  return Require(ParseAssumeRoleXml(response.body), endpoint);
}

Credentials Process(std::string_view command) {
  auto result = cloud::RunCommand(command, std::chrono::seconds{60});
  if (result.status != 0) {
    Fail(absl::StrCat("credential_process \"", command, "\" failed: ",
                      result.err.empty() ? result.out : result.err));
  }
  auto json = cloud::Json::Parse(result.out);
  if (!json || json->Integer("Version").value_or(0) != 1) {
    Fail(absl::StrCat("credential_process \"", command,
                      "\" did not print credentials of Version 1"));
  }
  return Require(ParseCredentialsJson(result.out), "credential_process");
}

std::string SsoToken(const Files& files, std::string_view profile,
                     std::string& region, const http::Proxy& proxy) {
  const auto session = files.Get(profile, "sso_session");
  std::string start_url;
  std::string key;
  bool refreshable = false;
  if (!session.empty()) {
    const auto* section = files.Find(absl::StrCat("sso-session ", session));
    if (!section) {
      Fail(absl::StrCat("The AWS profile \"", profile,
                        "\" names a missing sso-session \"", session, "\""));
    }
    auto value = [&](std::string_view name) {
      auto it = section->find(name);
      return it == section->end() ? std::string{} : it->second;
    };
    start_url = value("sso_start_url");
    region = value("sso_region");
    key = std::string{session};
    refreshable = true;
  } else {
    start_url = files.Get(profile, "sso_start_url");
    region = files.Get(profile, "sso_region");
    key = start_url;
  }
  irs::Sha1 hash;
  hash.Update(key);
  const auto hex = irs::ToHex(hash.Finish());
  const auto path = cloud::HomePath(
    absl::StrCat(".aws/sso/cache/", std::string_view{hex}, ".json"));
  auto text = ReadFile(path);
  if (!text) {
    Fail(absl::StrCat("The SSO session of the AWS profile \"", profile,
                      "\" has no cached token; run aws sso login"));
  }
  auto cached = cloud::Json::Parse(*text);
  if (!cached) {
    Fail(absl::StrCat("The SSO token cache \"", path, "\" is malformed"));
  }
  std::string token{cached->Text("accessToken")};
  const auto expires = cloud::ParseTime(cached->Text("expiresAt")).value_or(0);
  const auto now = cloud::UnixNow();
  if (now + cloud::kRefreshBefore < expires) {
    return token;
  }
  const auto refresh_token = cached->Text("refreshToken");
  if (refreshable && !refresh_token.empty()) {
    auto endpoint = EndpointUrl("sso-oidc", profile);
    if (endpoint.empty()) {
      endpoint = absl::StrCat("https://oidc.", region, ".amazonaws.com");
    }
    duckdb::JSONWriter writer;
    auto request = writer.CreateObject();
    request.AddString("clientId", cached->Text("clientId"));
    request.AddString("clientSecret", cached->Text("clientSecret"));
    request.AddString("grantType", "refresh_token");
    request.AddString("refreshToken", refresh_token);
    writer.SetRoot(request);
    const auto body = writer.ToString();
    const http::Header headers[] = {{"Content-Type", "application/json"}};
    auto response =
      Send(proxy, http::Method::Post, absl::StrCat(endpoint, "/token"), headers,
           body, kTimeout);
    if (response.status == 200) {
      auto refreshed = cloud::Json::Parse(response.body);
      if (refreshed && !refreshed->Text("accessToken").empty()) {
        token = std::string{refreshed->Text("accessToken")};
        const auto lifetime = refreshed->Integer("expiresIn").value_or(3600);
        duckdb::JSONWriter cache;
        auto root = cache.CreateObject();
        for (const auto* field : {"startUrl", "region", "clientId",
                                  "clientSecret", "registrationExpiresAt"}) {
          if (auto value = cached->Text(field); !value.empty()) {
            root.AddString(field, value);
          }
        }
        root.AddString("accessToken", token);
        root.AddString("expiresAt",
                       absl::FormatTime("%Y-%m-%dT%H:%M:%SZ",
                                        absl::FromUnixSeconds(now + lifetime),
                                        absl::UTCTimeZone()));
        auto rotated = refreshed->Text("refreshToken");
        root.AddString("refreshToken",
                       rotated.empty() ? refresh_token : rotated);
        cache.SetRoot(root);
        const auto temporary = absl::StrCat(path, ".", ::getpid());
        if (auto* file = std::fopen(temporary.c_str(), "w")) {
          const auto content = cache.ToString();
          const bool written = std::fwrite(content.data(), 1, content.size(),
                                           file) == content.size();
          std::fclose(file);
          if (!written || std::rename(temporary.c_str(), path.c_str()) != 0) {
            std::remove(temporary.c_str());
          }
        }
        return token;
      }
    }
  }
  if (now < expires) {
    return token;
  }
  Fail(absl::StrCat("The SSO session of the AWS profile \"", profile,
                    "\" has expired; run aws sso login"));
}

Credentials Sso(const Files& files, std::string_view profile,
                const http::Proxy& proxy) {
  std::string region;
  const auto token = SsoToken(files, profile, region, proxy);
  auto endpoint = EndpointUrl("sso", profile);
  if (endpoint.empty()) {
    endpoint = absl::StrCat("https://portal.sso.", region, ".amazonaws.com");
  }
  const auto url = absl::StrCat(
    endpoint, "/federation/credentials?account_id=",
    FormEncode(files.Get(profile, "sso_account_id")),
    "&role_name=", FormEncode(files.Get(profile, "sso_role_name")));
  const http::Header headers[] = {{"x-amz-sso_bearer_token", token}};
  auto response = Send(proxy, http::Method::Get, url, headers, {}, kTimeout);
  if (response.status != 200) {
    Fail(absl::StrCat("SSO GetRoleCredentials for the AWS profile \"", profile,
                      "\" failed: ", Describe(response)),
         cloud::ErrcodeForRefusal(response));
  }
  auto json = cloud::Json::Parse(response.body);
  const auto* role =
    json ? cloud::Json::Member(json->Root(), "roleCredentials") : nullptr;
  Credentials result{
    .access_key_id = std::string{cloud::Json::Text(role, "accessKeyId")},
    .secret_access_key =
      std::string{cloud::Json::Text(role, "secretAccessKey")},
    .session_token = std::string{cloud::Json::Text(role, "sessionToken")},
    .expiration = cloud::Json::Integer(role, "expiration").value_or(0) / 1000,
  };
  if (result.access_key_id.empty() || result.secret_access_key.empty()) {
    Fail(absl::StrCat("SSO returned no credentials for the AWS profile \"",
                      profile, "\""));
  }
  return result;
}

std::optional<Credentials> Static(const Files& files,
                                  std::string_view profile) {
  const auto key = files.Get(profile, "aws_access_key_id");
  const auto secret = files.Get(profile, "aws_secret_access_key");
  if (key.empty() || secret.empty()) {
    return std::nullopt;
  }
  return Credentials{
    .access_key_id = std::string{key},
    .secret_access_key = std::string{secret},
    .session_token = std::string{files.Get(profile, "aws_session_token")}};
}

std::optional<Credentials> FromProfile(const Files& files,
                                       std::string_view profile,
                                       std::string_view role_override,
                                       std::string_view external_override,
                                       std::string_view region, uint32_t depth,
                                       const http::Proxy& proxy);

Credentials RoleSource(const Files& files, std::string_view profile,
                       uint32_t depth, const http::Proxy& proxy) {
  const auto source = files.Get(profile, "source_profile");
  if (!source.empty()) {
    if (source == profile) {
      if (auto credentials = Static(files, profile)) {
        return *credentials;
      }
    }
    if (!files.Has(source)) {
      Fail(absl::StrCat("The AWS profile \"", profile,
                        "\" names a missing source_profile \"", source, "\""));
    }
    auto credentials = FromProfile(files, source, {}, {}, {}, depth + 1, proxy);
    if (!credentials) {
      Fail(absl::StrCat("The source_profile \"", source,
                        "\" of the AWS profile \"", profile,
                        "\" has no credentials"));
    }
    return *credentials;
  }
  const auto origin = files.Get(profile, "credential_source");
  if (absl::EqualsIgnoreCase(origin, "Environment")) {
    return Require(Environment(), "the environment");
  }
  if (absl::EqualsIgnoreCase(origin, "Ec2InstanceMetadata")) {
    return Require(Instance(), "the EC2 instance metadata service");
  }
  if (absl::EqualsIgnoreCase(origin, "EcsContainer")) {
    return Container();
  }
  if (auto credentials = Static(files, profile)) {
    return *credentials;
  }
  Fail(absl::StrCat("The AWS profile \"", profile,
                    "\" has a role_arn but no source_profile or "
                    "credential_source"));
}

std::optional<Credentials> FromProfile(const Files& files,
                                       std::string_view profile,
                                       std::string_view role_override,
                                       std::string_view external_override,
                                       std::string_view region, uint32_t depth,
                                       const http::Proxy& proxy) {
  if (depth > kMaxRoleDepth) {
    Fail(
      absl::StrCat("The AWS profile \"", profile, "\" chains too many roles"));
  }
  auto role = files.Get(profile, "role_arn");
  if (!role.empty() && !role_override.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Ambiguous role arn. Role_arn '", role,
                            "' defined in profile '", profile, "'. Role_arn '",
                            role_override, "' defined in secret statement"));
  }
  auto external = files.Get(profile, "external_id");
  if (!external.empty() && !external_override.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Ambiguous external id. external_id '", external,
              "' defined in profile '", profile, "'. external_id '",
              external_override, "' defined in secret statement"));
  }
  if (role.empty()) {
    role = role_override;
  }
  if (external.empty()) {
    external = external_override;
  }
  auto profile_region = files.Get(profile, "region");
  if (region.empty()) {
    region = profile_region;
  }
  if (!role.empty()) {
    const auto session = files.Get(profile, "role_session_name");
    const auto token_file = files.Get(profile, "web_identity_token_file");
    if (!token_file.empty() && files.Get(profile, "source_profile").empty() &&
        files.Get(profile, "credential_source").empty()) {
      return WebIdentity(role, token_file, session, region, profile, proxy);
    }
    const auto source = RoleSource(files, profile, depth, proxy);
    return AssumeRole(source, role, external, session,
                      files.Get(profile, "duration_seconds"), region, profile,
                      proxy);
  }
  if (!files.Get(profile, "sso_session").empty() ||
      !files.Get(profile, "sso_start_url").empty()) {
    return Sso(files, profile, proxy);
  }
  if (const auto command = files.Get(profile, "credential_process");
      !command.empty()) {
    return Process(command);
  }
  return Static(files, profile);
}

std::optional<Credentials> EnvironmentWebIdentity(const ChainOptions& options,
                                                  std::string_view profile) {
  std::string role = options.assume_role_arn;
  if (role.empty()) {
    role = cloud::Env("AWS_ROLE_ARN");
  }
  std::string file = options.web_identity_token_file;
  if (file.empty()) {
    file = cloud::Env("AWS_WEB_IDENTITY_TOKEN_FILE");
  }
  if (role.empty() || file.empty()) {
    return std::nullopt;
  }
  std::string session = options.session_name;
  if (session.empty()) {
    session = cloud::Env("AWS_ROLE_SESSION_NAME");
  }
  auto region = options.region;
  if (region.empty()) {
    region = ResolveRegion(profile);
  }
  return WebIdentity(role, file, session, region, profile, options.proxy);
}

bool ContainerConfigured() {
  return !cloud::Env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").empty() ||
         !cloud::Env("AWS_CONTAINER_CREDENTIALS_FULL_URI").empty();
}

}  // namespace

std::optional<Credentials> Environment() {
  auto key = cloud::Env("AWS_ACCESS_KEY_ID");
  if (key.empty()) {
    key = cloud::Env("AWS_ACCESS_KEY");
  }
  if (key.empty()) {
    return std::nullopt;
  }
  auto secret = cloud::Env("AWS_SECRET_ACCESS_KEY");
  if (secret.empty()) {
    secret = cloud::Env("AWS_SECRET_KEY");
  }
  return Credentials{.access_key_id = std::move(key),
                     .secret_access_key = std::move(secret),
                     .session_token = cloud::Env("AWS_SESSION_TOKEN")};
}

std::optional<Credentials> ParseCredentialsJson(std::string_view json) {
  auto document = cloud::Json::Parse(json);
  if (!document) {
    return std::nullopt;
  }
  Credentials result{
    .access_key_id = std::string{document->Text("AccessKeyId")},
    .secret_access_key = std::string{document->Text("SecretAccessKey")},
  };
  if (result.access_key_id.empty() || result.secret_access_key.empty()) {
    return std::nullopt;
  }
  result.session_token = document->Text("Token");
  if (result.session_token.empty()) {
    result.session_token = document->Text("SessionToken");
  }
  result.expiration =
    cloud::ParseTime(document->Text("Expiration")).value_or(0);
  return result;
}

std::optional<Credentials> ParseAssumeRoleXml(std::string_view text) {
  enum class Within {
    Nothing,
    Result,
    Credentials,
    Done,
  };
  Within within = Within::Nothing;
  bool found = false;
  Credentials out;
  std::string expiration;
  const bool parsed = cloud::ReadXml(
    text,
    [&](int depth, std::string_view name) {
      if (depth == 1 && within == Within::Nothing &&
          absl::EndsWith(name, "Result")) {
        within = Within::Result;
      } else if (depth == 2 && within == Within::Result && !found &&
                 name == "Credentials") {
        within = Within::Credentials;
        found = true;
      }
    },
    [&](int depth, std::string_view name, std::string_view value) {
      if (within == Within::Credentials && depth == 3) {
        if (name == "AccessKeyId") {
          out.access_key_id = value;
        } else if (name == "SecretAccessKey") {
          out.secret_access_key = value;
        } else if (name == "SessionToken") {
          out.session_token = value;
        } else if (name == "Expiration") {
          expiration = value;
        }
      } else if (within == Within::Credentials && depth == 2) {
        within = Within::Result;
      } else if (within == Within::Result && depth == 1) {
        within = Within::Done;
      }
    });
  if (!parsed || !found || out.access_key_id.empty() ||
      out.secret_access_key.empty()) {
    return std::nullopt;
  }
  out.expiration = cloud::ParseTime(expiration).value_or(0);
  return out;
}

std::string ProfileName(std::string_view requested) {
  if (!requested.empty()) {
    return std::string{requested};
  }
  for (const auto* name : {"AWS_PROFILE", "AWS_DEFAULT_PROFILE"}) {
    auto value = cloud::Env(name);
    if (!value.empty()) {
      return value;
    }
  }
  return "default";
}

std::string ResolveRegion(std::string_view profile) {
  for (const auto* name : {"AWS_REGION", "AWS_DEFAULT_REGION"}) {
    auto value = cloud::Env(name);
    if (!value.empty()) {
      return value;
    }
  }
  Files files;
  return std::string{files.Get(ProfileName(profile), "region")};
}

std::string EndpointUrl(std::string_view service, std::string_view profile) {
  if (absl::EqualsIgnoreCase(cloud::Env("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"),
                             "true")) {
    return {};
  }
  std::string variable = absl::StrCat("AWS_ENDPOINT_URL_", service);
  for (auto& c : variable) {
    c = c == '-' ? '_' : absl::ascii_toupper(static_cast<unsigned char>(c));
  }
  for (const auto& name : {variable, std::string{"AWS_ENDPOINT_URL"}}) {
    auto value = cloud::Env(name.c_str());
    if (!value.empty()) {
      return value;
    }
  }
  Files files;
  const auto name = ProfileName(profile);
  if (const auto services = files.Get(name, "services"); !services.empty()) {
    if (const auto* section = files.Find(absl::StrCat("services ", services))) {
      auto key = absl::StrCat(absl::StrReplaceAll(service, {{"-", "_"}}),
                              ".endpoint_url");
      if (auto it = section->find(key); it != section->end()) {
        return it->second;
      }
    }
  }
  return std::string{files.Get(name, "endpoint_url")};
}

std::optional<Credentials> Provider::Fetch() {
  const Files files;
  const auto profile = ProfileName(_options.profile);
  if (_options.chain.empty()) {
    if (auto credentials = Environment()) {
      return credentials;
    }
    if (files.Has(profile)) {
      if (auto credentials = FromProfile(files, profile, {}, {},
                                         _options.region, 0, _options.proxy)) {
        return credentials;
      }
    }
    if (auto credentials = EnvironmentWebIdentity(_options, profile)) {
      return credentials;
    }
    if (ContainerConfigured()) {
      return Container();
    }
    try {
      return Instance();
    } catch (const SqlError&) {
      return std::nullopt;
    }
  }
  std::exception_ptr failure;
  std::vector<std::string_view> items =
    absl::StrSplit(_options.chain, ';', absl::SkipWhitespace{});
  for (auto& item : items) {
    item = absl::StripAsciiWhitespace(item);
    if (item != "env" && item != "config" && item != "sso" &&
        item != "process" && item != "web_identity" && item != "container" &&
        item != "instance" && item != "sts") {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "Unknown provider found while parsing AWS credential chain string: '",
          item, "'"));
    }
  }
  for (const auto item : items) {
    try {
      std::optional<Credentials> credentials;
      if (item == "env") {
        credentials = Environment();
      } else if (item == "config") {
        if (files.Has(profile)) {
          credentials = FromProfile(files, profile, _options.assume_role_arn,
                                    _options.external_id, _options.region, 0,
                                    _options.proxy);
        }
      } else if (item == "sso") {
        if (files.Has(profile)) {
          credentials = Sso(files, profile, _options.proxy);
        }
      } else if (item == "process") {
        if (const auto command = files.Get(profile, "credential_process");
            !command.empty()) {
          credentials = Process(command);
        }
      } else if (item == "web_identity") {
        credentials = EnvironmentWebIdentity(_options, profile);
      } else if (item == "container") {
        if (ContainerConfigured()) {
          credentials = Container();
        } else if (items.size() == 1) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("Chain value 'container' requires container credentials to "
                    "be available: AWS_CONTAINER_CREDENTIALS_RELATIVE_URI or "
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI must be set in the "
                    "environment (ECS and EKS Pod Identity set these "
                    "automatically)"));
        }
      } else if (item == "instance") {
        credentials = Instance();
      } else {
        if (_options.assume_role_arn.empty()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("Chain value 'STS' is only supported with an "
                                  "ASSUME_ROLE_ARN value. If the selected "
                                  "profile uses STS, add \"CHAIN 'config'\""));
        }
        auto source = SharedProvider({.proxy = _options.proxy})->Current();
        if (!source) {
          Fail(
            "The default AWS credential chain found no credentials to "
            "assume the role with");
        }
        auto region = _options.region;
        if (region.empty()) {
          region = ResolveRegion(profile);
        }
        credentials = AssumeRole(*source, _options.assume_role_arn,
                                 _options.external_id, _options.session_name,
                                 {}, region, profile, _options.proxy);
      }
      if (credentials) {
        return credentials;
      }
    } catch (const DataException&) {
      throw;
    } catch (const SqlError&) {
      if (!failure) {
        failure = std::current_exception();
      }
    }
  }
  if (failure) {
    std::rethrow_exception(failure);
  }
  return std::nullopt;
}

std::shared_ptr<Provider> SharedProvider(const ChainOptions& options) {
  static absl::NoDestructor<absl::Mutex> mutex;
  static absl::NoDestructor<
    containers::NodeHashMap<ChainOptions, std::shared_ptr<Provider>>>
    providers;
  absl::MutexLock lock{mutex.get()};
  auto& slot = (*providers)[options];
  if (!slot) {
    slot = std::make_shared<Provider>(options);
  }
  return slot;
}

Provider& DefaultProvider() { return *SharedProvider({}); }

}  // namespace irs::aws
