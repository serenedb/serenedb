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

#pragma once

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/value.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/remote/cloud/aws/credentials.hpp"
#include "server/remote/cloud/token.hpp"
#include "server/remote/files/store.hpp"

namespace irs::httpfs::s3 {

inline constexpr const char* kUrlParameters =
  "s3_enable_deprecated_url_parameters";
inline constexpr const char* kSecretTypes[] = {"s3", "r2", "gcs", "aws"};

enum class Kind : uint8_t {
  S3,
  Gcs,
  R2,
};

enum class Style : uint8_t {
  Virtual,
  Path,
};

struct Route {
  Kind kind = Kind::S3;
  bool alias = false;
  std::string prefix;
};

bool IsHostName(std::string_view name);
bool ReservedScheme(std::string_view scheme);
std::optional<Route> MatchBuiltin(std::string_view url);
std::optional<Route> Match(std::string_view url,
                           std::span<const std::string> aliases);
std::vector<std::string> AliasPrefixes(const duckdb::RuntimeConfig& config);
duckdb::Value NormalizeAliases(const duckdb::Value& aliases);
Style ParseStyle(std::string_view style);

struct Endpoint {
  bool https = true;
  uint16_t port = 0;
  bool ipv6 = false;
  std::string host;
  std::string base_path;

  static Endpoint Parse(std::string_view text, bool https);

  bool Empty() const noexcept { return host.empty(); }
  bool Address() const noexcept;
  bool DefaultPort() const noexcept {
    return port == 0 || port == (https ? 443 : 80);
  }
  std::string Authority() const;
  std::string Canonical() const;
};

struct SseKey {
  std::string key;
  std::string md5;

  static SseKey Create(std::string_view key);
  bool operator==(const SseKey&) const = default;
};

struct Config {
  struct Transport {
    http::Options options;
    std::vector<std::pair<std::string, std::string>> extra;
  };

  Route route;
  Kind profile = Kind::S3;
  bool automatic = true;
  Style style = Style::Virtual;
  bool compatibility = false;
  bool url_parameters = false;
  bool requester_pays = false;
  bool refresh = true;
  Endpoint endpoint;
  std::string region;
  aws::Credentials credentials;
  std::shared_ptr<aws::Provider> provider;
  std::string bearer;
  std::shared_ptr<cloud::TokenSource> tokens;
  std::string kms_key_id;
  std::optional<SseKey> sse;
  std::string user_project;
  std::shared_ptr<const Transport> refreshed;
  std::shared_ptr<const duckdb::KeyValueSecret> secret;

  bool Anonymous() const noexcept {
    return !provider && !tokens && bearer.empty() && credentials.Empty();
  }
  bool Bearer() const noexcept {
    return route.kind == Kind::Gcs && (tokens || !bearer.empty());
  }
  UploadPolicy Policy() const;
  uint32_t DeleteBatch() const noexcept {
    return profile == Kind::R2 ? 700 : 1000;
  }
};

Config Resolve(duckdb::optional_ptr<duckdb::FileOpener> opener,
               std::string_view path,
               const duckdb::KeyValueSecret* refused = nullptr);

http::Options RequestOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                             std::string_view path);

struct Object {
  std::string bucket;
  std::string key;
  std::string query;
  Version version;
};

Object ParseObject(std::string_view url, const Config& config);

Version ParseVersion(VersionKind kind, std::string_view value);

std::string Display(std::string_view url, const Config& config);

std::string LegacyUrlHint(const Config& config, std::string_view url);

std::string Md5Base64(std::string_view data);

}  // namespace irs::httpfs::s3
