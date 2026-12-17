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

#include "iresearch/httpfs/s3/config.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <openssl/md5.h>

#include <array>
#include <iresearch/cloud/gcp/credentials.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/httpfs/secrets.hpp>
#include <iresearch/httpfs/settings.hpp>
#include <iresearch/main/secret/secret_manager.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>

namespace irs::httpfs::s3 {
namespace {

constexpr std::array<std::pair<std::string_view, Kind>, 7> kBuiltin{{
  {"s3://", Kind::S3},
  {"s3a://", Kind::S3},
  {"s3n://", Kind::S3},
  {"gcs://", Kind::Gcs},
  {"gs://", Kind::Gcs},
  {"gcss://", Kind::Gcs},
  {"r2://", Kind::R2},
}};

constexpr const char* kSecretTypes[] = {"s3", "r2", "gcs", "aws"};
constexpr const char* kRequestSecretTypes[] = {"s3", "r2", "gcs", "aws",
                                               "http"};

bool ValidScheme(std::string_view scheme) {
  if (scheme.empty() ||
      !absl::ascii_isalpha(static_cast<unsigned char>(scheme[0]))) {
    return false;
  }
  return absl::c_all_of(scheme.substr(1), [](char c) {
    return absl::ascii_isalnum(static_cast<unsigned char>(c)) || c == '+' ||
           c == '-' || c == '.';
  });
}

bool ReservedScheme(std::string_view scheme) {
  const auto prefix = absl::StrCat(scheme, "://");
  return absl::c_any_of(
           kBuiltin,
           [&](const auto& entry) { return entry.first == prefix; }) ||
         duckdb::FileSystem::IsRemoteFile(prefix) || scheme == "file" ||
         scheme == "abfs";
}

bool ValidIpv4(std::string_view address) {
  std::vector<std::string_view> parts = absl::StrSplit(address, '.');
  if (parts.size() != 4) {
    return false;
  }
  return absl::c_all_of(parts, [](std::string_view part) {
    uint32_t value = 0;
    return !part.empty() && part.size() <= 3 &&
           absl::c_all_of(
             part,
             [](char c) {
               return absl::ascii_isdigit(static_cast<unsigned char>(c));
             }) &&
           absl::SimpleAtoi(part, &value) && value <= 255;
  });
}

bool ValidIpv6Groups(std::string_view section, bool ipv4, size_t& groups) {
  if (section.empty()) {
    return true;
  }
  std::vector<std::string_view> parts = absl::StrSplit(section, ':');
  for (size_t i = 0; i != parts.size(); ++i) {
    const auto part = parts[i];
    if (part.empty()) {
      return false;
    }
    if (part.find('.') != std::string_view::npos) {
      if (!ipv4 || i + 1 != parts.size() || !ValidIpv4(part)) {
        return false;
      }
      groups += 2;
      continue;
    }
    if (part.size() > 4 || !absl::c_all_of(part, [](char c) {
          return absl::ascii_isxdigit(static_cast<unsigned char>(c));
        })) {
      return false;
    }
    ++groups;
  }
  return true;
}

bool ValidIpv6(std::string_view address) {
  if (address.empty() || address.find('%') != std::string_view::npos) {
    return false;
  }
  const auto compressed = address.find("::");
  size_t groups = 0;
  if (compressed == std::string_view::npos) {
    return ValidIpv6Groups(address, true, groups) && groups == 8;
  }
  if (address.find("::", compressed + 2) != std::string_view::npos) {
    return false;
  }
  return ValidIpv6Groups(address.substr(0, compressed), false, groups) &&
         ValidIpv6Groups(address.substr(compressed + 2), true, groups) &&
         groups < 8;
}

uint16_t ParsePort(std::string_view text) {
  uint32_t port = 0;
  if (text.empty() ||
      !absl::c_all_of(text,
                      [](char c) {
                        return absl::ascii_isdigit(
                          static_cast<unsigned char>(c));
                      }) ||
      !absl::SimpleAtoi(text, &port) || port == 0 || port > 65535) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid S3 endpoint port '", text, "'"));
  }
  return static_cast<uint16_t>(port);
}

bool R2Endpoint(const Endpoint& endpoint) {
  constexpr std::string_view kSuffix = ".r2.cloudflarestorage.com";
  if (!absl::EndsWith(endpoint.host, kSuffix)) {
    return false;
  }
  const auto prefix = std::string_view{endpoint.host}.substr(
    0, endpoint.host.size() - kSuffix.size());
  const auto dot = prefix.find('.');
  if (prefix.empty() || dot == 0) {
    return false;
  }
  if (dot == std::string_view::npos) {
    return true;
  }
  const auto jurisdiction = prefix.substr(dot + 1);
  return jurisdiction == "eu" || jurisdiction == "us" ||
         jurisdiction == "fedramp";
}

bool AwsEndpoint(const Endpoint& endpoint) {
  return endpoint.Empty() || (absl::StartsWith(endpoint.host, "s3.") &&
                              absl::EndsWith(endpoint.host, ".amazonaws.com"));
}

Route RoutedUrl(std::string_view url) {
  if (auto route = MatchBuiltin(url)) {
    return *route;
  }
  const auto scheme = url.find("://");
  if (scheme == std::string_view::npos) {
    std::vector<std::string_view> prefixes;
    for (const auto& [prefix, kind] : kBuiltin) {
      prefixes.push_back(prefix);
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("URL needs to start with ",
                            absl::StrJoin(prefixes, ", "),
                            " (or a scheme listed in the "
                            "'s3_url_scheme_aliases' setting)"));
  }
  return {Kind::S3, absl::AsciiStrToLower(url.substr(0, scheme + 3)), true};
}

class Reader final : public duckdb::KeyValueSecretReader {
 public:
  Reader(duckdb::FileOpener& opener, duckdb::FileOpenerInfo& info)
    : KeyValueSecretReader{opener, &info,
                           const_cast<const char**>(kSecretTypes),
                           std::size(kSecretTypes)} {
    duckdb::Value value;
    TryGetSecretKeyOrSetting(
      duckdb::Identifier{"enable_global_s3_configuration"},
      duckdb::Identifier{"enable_global_s3_configuration"}, value);
    _environment = value.IsNull() || value.GetValue<bool>();
  }

  bool Environment() const noexcept { return _environment; }
  bool Anonymous() const noexcept { return Provider() == "none"; }
  std::string_view Provider() const noexcept {
    return secret ? std::string_view{secret->GetProvider().GetIdentifierName()}
                  : std::string_view{};
  }

  template<typename T>
  duckdb::SettingLookupResult Get(std::string_view key,
                                  std::string_view setting, T& out) {
    duckdb::Value value;
    auto result = TryGetSecretKeyOrSetting(duckdb::Identifier{key},
                                           duckdb::Identifier{setting}, value);
    if (!value.IsNull() &&
        !(result && result.GetScope() == duckdb::SettingScope::GLOBAL &&
          !_environment)) {
      out = value.GetValue<T>();
    }
    return result;
  }

  template<typename T>
  bool Secret(std::string_view key, T& out) {
    duckdb::Value value;
    if (!TryGetSecretKey(duckdb::Identifier{key}, value) || value.IsNull()) {
      return false;
    }
    out = value.GetValue<T>();
    return true;
  }

 private:
  bool _environment = true;
};

class GoogleReader final : public duckdb::KeyValueSecretReader {
 public:
  GoogleReader(duckdb::FileOpener& opener, duckdb::FileOpenerInfo& info)
    : KeyValueSecretReader{opener, &info, "gcp"} {}

  bool Matched() const noexcept { return secret != nullptr; }
  std::string_view Provider() const noexcept {
    return std::string_view{secret->GetProvider().GetIdentifierName()};
  }
  std::string Text(std::string_view key) {
    duckdb::Value value;
    if (!TryGetSecretKey(duckdb::Identifier{key}, value) || value.IsNull()) {
      return {};
    }
    return value.ToString();
  }
};

void ApplyGoogle(duckdb::FileOpener& opener, duckdb::FileOpenerInfo& info,
                 std::string_view gcs_provider, Config& config) {
  if (!config.credentials.Empty() || !config.bearer.empty()) {
    return;
  }
  auto proxy = [&] { return RequestOptions(&opener, info).proxy; };
  if (gcs_provider == "credential_chain") {
    config.tokens = gcp::Default(gcp::kScope, proxy());
    return;
  }
  GoogleReader reader{opener, info};
  if (!reader.Matched()) {
    return;
  }
  const auto provider = reader.Provider();
  if (provider == "access_token") {
    config.bearer = reader.Text("access_token");
  } else if (provider == "service_account") {
    config.tokens = gcp::FromFile(reader.Text("service_account_key_path"),
                                  gcp::kScope, proxy());
  } else {
    config.tokens = gcp::Default(gcp::kScope, proxy());
  }
}

std::string_view NextParameter(std::string_view& query) {
  const auto amp = query.find('&');
  auto parameter = query.substr(0, amp);
  query =
    amp == std::string_view::npos ? std::string_view{} : query.substr(amp + 1);
  return parameter;
}

containers::FlatHashMap<std::string, std::string> QueryParameters(
  std::string_view query) {
  containers::FlatHashMap<std::string, std::string> result;
  while (!query.empty()) {
    const auto parameter = NextParameter(query);
    const auto equals = parameter.find('=');
    if (equals == 0 || parameter.empty()) {
      continue;
    }
    auto key = duckdb::StringUtil::URLDecode(
      std::string{parameter.substr(0, equals)}, true);
    auto value = equals == std::string_view::npos
                   ? std::string{}
                   : duckdb::StringUtil::URLDecode(
                       std::string{parameter.substr(equals + 1)}, true);
    if (!result.try_emplace(key, std::move(value)).second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Duplicate S3 URL query parameter '", key, "'"));
    }
  }
  return result;
}

bool Flag(std::string_view value, std::string_view name) {
  if (value == "true") {
    return true;
  }
  if (value == "false") {
    return false;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Incorrect setting found for ", name,
                          ", allowed values are: 'true' or 'false'"));
}

Version TakeVersion(Kind kind,
                    containers::FlatHashMap<std::string, std::string>& params) {
  Version result;
  for (const auto [name, version] :
       {std::pair{"s3_version_id", VersionKind::S3VersionId},
        std::pair{"gcs_generation", VersionKind::GcsGeneration}}) {
    auto it = params.find(name);
    if (it == params.end()) {
      continue;
    }
    if (version == VersionKind::GcsGeneration && kind != Kind::Gcs) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(name, " is only supported for GCS URLs"));
    }
    if (result.IsSet()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(name, " and ",
                result.kind == VersionKind::S3VersionId ? "s3_version_id"
                                                        : "gcs_generation",
                " cannot be combined"));
    }
    result = ParseVersion(version, it->second);
    params.erase(it);
  }
  return result;
}

struct Raw {
  Route route;
  std::string endpoint;
  bool explicit_endpoint = false;
  std::string url_style;
  bool use_ssl = true;
  bool compatibility = false;
  bool url_parameters = false;
  bool chain = false;
  http::Proxy proxy;
  Config config;
};

void SetEndpoint(Raw& raw, std::string endpoint) {
  raw.explicit_endpoint = !absl::StripAsciiWhitespace(endpoint).empty();
  raw.endpoint = std::move(endpoint);
}

void ApplyUrl(std::string_view path, Raw& raw) {
  if (!raw.config.url_parameters) {
    return;
  }
  const auto question = path.find('?');
  if (question == std::string_view::npos) {
    return;
  }
  auto params = QueryParameters(path.substr(question + 1));
  auto& config = raw.config;
  auto take = [&](std::string_view name, auto&& apply) {
    auto it = params.find(name);
    if (it != params.end()) {
      apply(it->second);
      params.erase(it);
    }
  };
  take("s3_region", [&](std::string& value) { config.region = value; });
  take("s3_access_key_id",
       [&](std::string& value) { config.credentials.access_key_id = value; });
  take("s3_secret_access_key", [&](std::string& value) {
    config.credentials.secret_access_key = value;
  });
  take("s3_session_token",
       [&](std::string& value) { config.credentials.session_token = value; });
  take("s3_use_ssl",
       [&](std::string& value) { raw.use_ssl = Flag(value, "s3_use_ssl"); });
  take("s3_endpoint",
       [&](std::string& value) { SetEndpoint(raw, std::move(value)); });
  take("s3_url_style", [&](std::string& value) { raw.url_style = value; });
  take("s3_requester_pays", [&](std::string& value) {
    config.requester_pays = Flag(value, "s3_requester_pays");
  });
  take("s3_sse_c_key", [&](std::string& value) {
    if (value.empty()) {
      config.sse.reset();
      return;
    }
    absl::StrReplaceAll({{" ", "+"}}, &value);
    try {
      config.sse = SseKey::Create(value);
    } catch (const irs::SqlException& ex) {
      if (ex.Error().errcode != ERRCODE_INVALID_PARAMETER_VALUE) {
        throw;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Incorrect setting found for s3_sse_c_key, "
                              "expected a base64-encoded 256-bit key "
                              "(percent-encode '+' as %2B, '/' as %2F and '=' "
                              "as %3D)"));
    }
  });
  if (raw.route.kind == Kind::Gcs) {
    take("gcs_user_project",
         [&](std::string& value) { config.user_project = value; });
  }
  TakeVersion(raw.route.kind, params);
  if (!params.empty()) {
    auto supported = std::string{
      "'s3_region', 's3_access_key_id', 's3_secret_access_key', "
      "'s3_session_token',\n's3_endpoint', 's3_url_style', 's3_use_ssl', "
      "'s3_requester_pays', 's3_sse_c_key', 's3_version_id'"};
    if (raw.route.kind == Kind::Gcs) {
      supported += ", 'gcs_user_project', 'gcs_generation'";
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Invalid query parameters found. Supported parameters are:\n",
              supported));
  }
}

Config Finish(Raw raw, std::string_view path) {
  auto& config = raw.config;
  config.compatibility = raw.compatibility;
  config.url_parameters = raw.url_parameters && !raw.compatibility;
  ApplyUrl(path, raw);
  auto& credentials = config.credentials;
  config.route = raw.route;
  if (raw.route.kind == Kind::Gcs) {
    if (absl::StripAsciiWhitespace(raw.endpoint).empty()) {
      raw.endpoint = "storage.googleapis.com";
      raw.explicit_endpoint = false;
    }
    if (raw.url_style.empty()) {
      raw.url_style = "path";
    }
    if (config.region.empty() && config.bearer.empty() && !config.tokens &&
        !credentials.Empty()) {
      config.region = "auto";
    }
  }
  if (raw.route.kind == Kind::S3 && raw.chain && credentials.Empty() &&
      config.bearer.empty()) {
    auto provider = aws::SharedProvider({.proxy = raw.proxy});
    if (provider->Current()) {
      config.provider = std::move(provider);
    }
  }
  config.style = ParseStyle(raw.url_style);
  if (raw.route.kind == Kind::Gcs && config.requester_pays &&
      config.user_project.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("GCS Requester Pays requires a billing project; set USER_PROJECT "
              "in the GCS secret, or set gcs_user_project.",
              LegacyUrlHint(config, path)));
  }
  const bool unresolved = absl::StripAsciiWhitespace(raw.endpoint).empty();
  if ((raw.route.alias || raw.route.kind == Kind::R2) && unresolved) {
    if (raw.route.kind == Kind::R2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("R2 requires an endpoint; set ACCOUNT_ID or ENDPOINT in the "
                "R2 secret",
                LegacyUrlHint(config, path)));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("An aliased URL scheme requires an endpoint; provide ENDPOINT "
              "in the secret, set s3_endpoint",
              LegacyUrlHint(config, path)));
  }
  config.endpoint = Endpoint::Parse(raw.endpoint, raw.use_ssl);
  config.automatic = !raw.explicit_endpoint;
  if (raw.route.kind == Kind::S3 && !raw.route.alias &&
      config.endpoint.host == "s3.amazonaws.com" &&
      config.endpoint.base_path.empty() && config.endpoint.DefaultPort()) {
    config.automatic = true;
  }
  if (raw.route.kind == Kind::S3 &&
      (config.automatic || AwsEndpoint(config.endpoint))) {
    if (config.region.empty()) {
      if (credentials.access_key_id.empty() && !config.provider) {
        if (config.automatic) {
          config.endpoint.host = "s3.amazonaws.com";
        }
      } else {
        config.region = "us-east-1";
      }
    }
    if (config.automatic && !config.region.empty()) {
      config.endpoint.host =
        absl::StrCat("s3.", config.region, ".amazonaws.com");
    }
  }
  config.profile = raw.route.kind == Kind::Gcs ? Kind::Gcs
                   : raw.route.kind == Kind::R2 || R2Endpoint(config.endpoint)
                     ? Kind::R2
                     : Kind::S3;
  if (config.sse) {
    if (!config.kms_key_id.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("SSE_C_KEY and KMS_KEY_ID cannot be configured together"));
    }
    if (config.profile != Kind::S3) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SSE_C_KEY is only supported for S3-compatible endpoints"));
    }
    if (!config.endpoint.https) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("SSE_C_KEY requires an HTTPS endpoint"));
    }
    if (credentials.access_key_id.empty() ||
        credentials.secret_access_key.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "SSE_C_KEY requires both KEY_ID and SECRET for signed S3 requests"));
    }
  }
  return std::move(config);
}

}  // namespace

std::optional<Route> MatchBuiltin(std::string_view url) {
  for (const auto& [prefix, kind] : kBuiltin) {
    if (absl::StartsWithIgnoreCase(url, prefix)) {
      return Route{kind, std::string{prefix}, false};
    }
  }
  return std::nullopt;
}

std::optional<Route> Match(std::string_view url,
                           std::span<const std::string> aliases) {
  if (auto route = MatchBuiltin(url)) {
    return route;
  }
  for (const auto& prefix : aliases) {
    if (absl::StartsWithIgnoreCase(url, prefix)) {
      return Route{Kind::S3, prefix, true};
    }
  }
  return std::nullopt;
}

std::vector<std::string> AliasPrefixes(const duckdb::DBConfig& config) {
  duckdb::Value value;
  if (!config.TryGetCurrentSetting("s3_url_scheme_aliases", value) ||
      value.IsNull() || value.type().id() != duckdb::LogicalTypeId::LIST) {
    return {};
  }
  std::vector<std::string> result;
  for (const auto& element : duckdb::ListValue::GetChildren(value)) {
    if (element.IsNull()) {
      continue;
    }
    auto alias = absl::AsciiStrToLower(element.ToString());
    if (ValidScheme(alias) && !ReservedScheme(alias)) {
      result.push_back(alias + "://");
    }
  }
  return result;
}

duckdb::Value NormalizeAliases(const duckdb::Value& aliases) {
  std::vector<duckdb::Value> normalized;
  std::vector<std::string> seen;
  if (!aliases.IsNull()) {
    for (const auto& element : duckdb::ListValue::GetChildren(aliases)) {
      if (element.IsNull()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("s3_url_scheme_aliases does not accept NULL elements"));
      }
      auto alias = std::string{
        absl::StripAsciiWhitespace(absl::AsciiStrToLower(element.ToString()))};
      if (!ValidScheme(alias)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Invalid URL scheme alias '", element.ToString(),
                  "': provide bare scheme names such as 'oss'"));
      }
      if (ReservedScheme(alias)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Scheme '", alias,
                  "' is already handled by a built-in filesystem and cannot "
                  "be added to 's3_url_scheme_aliases'"));
      }
      if (absl::c_find(seen, alias) != seen.end()) {
        continue;
      }
      seen.push_back(alias);
      normalized.emplace_back(std::move(alias));
    }
  }
  return duckdb::Value::LIST(duckdb::LogicalType::VARCHAR,
                             std::move(normalized));
}

Style ParseStyle(std::string_view style) {
  if (style.empty() || style == "vhost" || style == "virtual") {
    return Style::Virtual;
  }
  if (style == "path") {
    return Style::Path;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Invalid S3 URL style '", style,
                          "': expected 'vhost', 'virtual', 'path', or an "
                          "empty string"));
}

Endpoint Endpoint::Parse(std::string_view text, bool https) {
  Endpoint result{.https = https};
  auto input = absl::StripAsciiWhitespace(text);
  if (input.empty()) {
    return result;
  }
  if (input.find_first_of("?#") != std::string_view::npos) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("S3 endpoints cannot contain a query string or fragment"));
  }
  const auto slash = input.find('/');
  const auto scheme = input.find("://");
  if (scheme != std::string_view::npos &&
      (slash == std::string_view::npos || scheme < slash)) {
    const auto name = absl::AsciiStrToLower(input.substr(0, scheme));
    if (name == "http") {
      result.https = false;
    } else if (name == "https") {
      result.https = true;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Unsupported S3 endpoint scheme '", name, "'"));
    }
    input = input.substr(scheme + 3);
  }
  const auto path = input.find('/');
  const auto authority = input.substr(0, path);
  if (authority.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("S3 endpoint authority cannot be empty"));
  }
  if (authority.find('@') != std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("S3 endpoints cannot contain user information"));
  }
  if (authority[0] == '[') {
    const auto bracket = authority.find(']');
    if (bracket == std::string_view::npos || bracket == 1 ||
        !ValidIpv6(authority.substr(1, bracket - 1))) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid bracketed IPv6 S3 endpoint"));
    }
    result.host = absl::AsciiStrToLower(authority.substr(1, bracket - 1));
    result.ipv6 = true;
    if (bracket + 1 < authority.size()) {
      if (authority[bracket + 1] != ':') {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Invalid bracketed IPv6 S3 endpoint authority"));
      }
      result.port = ParsePort(authority.substr(bracket + 2));
    }
  } else {
    const auto colon = authority.find(':');
    if (colon != std::string_view::npos &&
        authority.find(':', colon + 1) != std::string_view::npos) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("IPv6 S3 endpoints must use brackets"));
    }
    const auto host = authority.substr(0, colon);
    if (host.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("S3 endpoint host cannot be empty"));
    }
    if (!absl::c_all_of(host, [](char c) {
          return absl::ascii_isalnum(static_cast<unsigned char>(c)) ||
                 c == '-' || c == '.' || c == '_';
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid S3 endpoint host"));
    }
    result.host = absl::AsciiStrToLower(host);
    if (colon != std::string_view::npos) {
      result.port = ParsePort(authority.substr(colon + 1));
    }
  }
  if (path != std::string_view::npos) {
    auto base = input.substr(path);
    for (size_t i = 0; i < base.size(); ++i) {
      if (base[i] == '\\') {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("S3 endpoint paths cannot contain backslashes"));
      }
      if (base[i] == '%' &&
          (i + 2 >= base.size() ||
           !absl::ascii_isxdigit(static_cast<unsigned char>(base[i + 1])) ||
           !absl::ascii_isxdigit(static_cast<unsigned char>(base[i + 2])))) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("S3 endpoint paths contain an invalid percent escape"));
      }
    }
    for (const auto segment : absl::StrSplit(base, '/')) {
      if (segment == "." || segment == "..") {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("S3 endpoint paths cannot contain '.' or '..' segments"));
      }
    }
    while (!base.empty() && base.back() == '/') {
      base.remove_suffix(1);
    }
    result.base_path = base;
  }
  return result;
}

bool Endpoint::Address() const noexcept { return ipv6 || ValidIpv4(host); }

std::string Endpoint::Authority() const {
  auto result = ipv6 ? absl::StrCat("[", host, "]") : host;
  if (!DefaultPort()) {
    absl::StrAppend(&result, ":", port);
  }
  return result;
}

std::string Endpoint::Canonical() const {
  return absl::StrCat(https ? "https://" : "http://", Authority(), base_path);
}

SseKey SseKey::Create(std::string_view key) {
  std::string decoded;
  if (!absl::Base64Unescape(key, &decoded) || decoded.size() != 32 ||
      absl::Base64Escape(decoded) != key) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("SSE_C_KEY must be a valid base64-encoded 256-bit key"));
  }
  unsigned char digest[MD5_DIGEST_LENGTH];
  MD5(reinterpret_cast<const unsigned char*>(decoded.data()), decoded.size(),
      digest);
  return {std::string{key},
          absl::Base64Escape(
            {reinterpret_cast<const char*>(digest), sizeof(digest)})};
}

UploadPolicy Config::Policy() const {
  constexpr uint64_t kMiB = uint64_t{1} << 20;
  constexpr uint64_t kGiB = kMiB << 10;
  if (profile == Kind::R2) {
    return {.adaptive = false,
            .min_part = 8 * kMiB,
            .max_part = 5 * kGiB - 5 * kMiB,
            .max_parts = 10000,
            .max_object = 5 * 1024 * kGiB - 5 * kGiB};
  }
  return {.adaptive = true,
          .min_part = 5 * kMiB,
          .max_part = 5 * kGiB,
          .max_parts = 10000,
          .checksum = profile == Kind::S3};
}

Config Resolve(duckdb::optional_ptr<duckdb::FileOpener> opener,
               std::string_view path, bool proactive) {
  Raw raw;
  raw.route = RoutedUrl(path);
  if (!opener) {
    return Finish(std::move(raw), path);
  }
  auto& config = raw.config;
  config.refresh =
    Setting(opener, "httpfs_enable_credential_refresh", config.refresh);
  duckdb::FileOpenerInfo info{std::string{path}};
  std::optional<Reader> reader{std::in_place, *opener, info};
  int64_t expiration = 0;
  if (proactive && config.refresh &&
      reader->Secret("expiration_epoch_ms", expiration) &&
      Expiring(expiration)) {
    if (auto context = duckdb::FileOpener::TryGetClientContext(opener)) {
      bool refreshed = false;
      {
        absl::MutexLock lock{&SecretRefreshMutex()};
        refreshed = RefreshSecrets(*context, path, true);
      }
      if (refreshed) {
        reader.emplace(*opener, info);
      }
    }
  }
  auto& credentials = config.credentials;
  reader->Get("region", "s3_region", config.region);
  const bool key = static_cast<bool>(
    reader->Get("key_id", "s3_access_key_id", credentials.access_key_id));
  const bool secret = static_cast<bool>(reader->Get(
    "secret", "s3_secret_access_key", credentials.secret_access_key));
  raw.chain = !key && !secret && reader->Environment() && !reader->Anonymous();
  reader->Get("session_token", "s3_session_token", credentials.session_token);
  const bool environment = raw.chain && raw.route.kind != Kind::S3;
  if (environment) {
    raw.chain = false;
  }
  reader->Get("use_ssl", "s3_use_ssl", raw.use_ssl);
  reader->Get("kms_key_id", "s3_kms_key_id", config.kms_key_id);
  std::string sse;
  if (reader->Secret("sse_c_key", sse)) {
    config.sse = SseKey::Create(sse);
  }
  if (!reader->Secret("url_compatibility_mode", raw.compatibility) &&
      !reader->Secret("s3_url_compatibility_mode", raw.compatibility)) {
    reader->Get("url_compatibility_mode", "s3_url_compatibility_mode",
                raw.compatibility);
  }
  raw.url_parameters = Setting(opener, kUrlParameters, false);
  reader->Get("requester_pays", "s3_requester_pays", config.requester_pays);
  std::string endpoint;
  auto endpoint_from = reader->Get("endpoint", "s3_endpoint", endpoint);
  auto style_from = reader->Get("url_style", "s3_url_style", raw.url_style);
  if (raw.route.kind == Kind::Gcs) {
    if (endpoint_from &&
        endpoint_from.GetScope() == duckdb::SettingScope::SECRET) {
      SetEndpoint(raw, std::move(endpoint));
    }
    if (raw.url_style.empty() || !style_from ||
        style_from.GetScope() != duckdb::SettingScope::SECRET) {
      raw.url_style = "path";
    }
    reader->Get("user_project", "gcs_user_project", config.user_project);
    reader->Secret("bearer_token", config.bearer);
    ApplyGoogle(*opener, info, reader->Provider(), config);
  } else {
    SetEndpoint(raw, std::move(endpoint));
  }
  if (environment && !config.tokens && config.bearer.empty()) {
    if (auto found = aws::Environment()) {
      credentials = std::move(*found);
    }
  }
  if (raw.chain) {
    raw.proxy = RequestOptions(opener, info).proxy;
  }
  return Finish(std::move(raw), path);
}

http::Options RequestOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                             duckdb::FileOpenerInfo& info) {
  const auto merge = Setting(opener, "merge_http_secret_into_s3_request", true);
  return HttpOptions(
    opener, info,
    std::span{kRequestSecretTypes, std::size(kRequestSecretTypes) - !merge});
}

Object ParseObject(std::string_view url, const Config& config) {
  const auto prefix_end = url.find("//") + 2;
  const auto slash = url.find('/', prefix_end);
  if (slash == std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("URL needs to contain a '/' after the host"));
  }
  Object result;
  result.bucket = url.substr(prefix_end, slash - prefix_end);
  if (result.bucket.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("URL needs to contain a bucket name"));
  }
  auto key = url.substr(slash);
  if (config.url_parameters) {
    const auto question = url.find('?');
    if (question != std::string_view::npos) {
      result.query = url.substr(question + 1);
      key = url.substr(slash, question - slash);
    }
  }
  if (key.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("URL needs to contain key"));
  }
  result.key = key.substr(1);
  if (!result.query.empty()) {
    auto params = QueryParameters(result.query);
    result.version = TakeVersion(config.route.kind, params);
  }
  return result;
}

Version ParseVersion(VersionKind kind, std::string_view value) {
  if (kind == VersionKind::S3VersionId) {
    if (value.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("s3_version_id cannot be empty"));
    }
    return {kind, std::string{value}};
  }
  uint64_t generation = 0;
  if (value.empty() ||
      !absl::c_all_of(value,
                      [](char c) {
                        return absl::ascii_isdigit(
                          static_cast<unsigned char>(c));
                      }) ||
      !absl::SimpleAtoi(value, &generation) || generation == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("gcs_generation must be a positive uint64 decimal"));
  }
  return {kind, absl::StrCat(generation)};
}

std::string Display(std::string_view url, const Config& config) {
  if (!config.url_parameters) {
    return std::string{url};
  }
  return std::string{url.substr(0, url.find('?'))};
}

std::string LegacyUrlHint(const Config& config, std::string_view url) {
  if (config.url_parameters || config.compatibility ||
      url.find('?') == std::string_view::npos) {
    return {};
  }
  return absl::StrCat(
    "\nS3 URL parameters are disabled by default: '?' and the following text "
    "are part of the object key. If this workflow requires legacy behavior, "
    "opt in with SET ",
    kUrlParameters,
    " = true. URL compatibility mode must also be disabled to interpret URL "
    "parameters. The setting cannot be re-enabled in this database instance "
    "after it has been explicitly set to false.");
}

}  // namespace irs::httpfs::s3
