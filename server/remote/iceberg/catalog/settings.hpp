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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/remote/source.hpp"

namespace sdb::remote {

enum class IcebergEndpoint : uint8_t {
  Rest,
  Glue,
  S3Tables,
};

enum class IcebergLogin : uint8_t {
  OAuth2,
  Google,
  SigV4,
  None,
};

enum class IcebergDelegation : uint8_t {
  None,
  VendedCredentials,
};

enum class IcebergResolution : uint8_t {
  Lazy,
  Eager,
};

struct IcebergCredentials {
  explicit IcebergCredentials(const catalog::Options& options);

  bool CanLogIn() const noexcept {
    return !client_id.empty() && !client_secret.empty() && !server_uri.empty();
  }

  std::string token;
  std::string client_id;
  std::string client_secret;
  std::string refresh_token;
  std::string scope;
  std::string server_uri;
  std::string client_email;
  std::string private_key;
  std::string private_key_id;
  std::string token_uri;
  std::vector<std::pair<std::string, std::string>> headers;
  int64_t expires_in = 0;
  bool guessed_server_uri = false;
};

void CheckIcebergLogin(const IcebergCredentials& credentials);

struct IcebergSettings {
  explicit IcebergSettings(const catalog::Options& options);

  std::string uri;
  std::string uri_secret;
  std::string warehouse;
  std::string default_region;
  std::string signing_service;
  std::string signing_region;
  IcebergCredentials credentials;
  IcebergEndpoint endpoint;
  IcebergLogin login;
  bool vended_credentials;
  bool stage_create_tables;
  bool multi_table_commit;
  bool skip_create_table_metadata_updates;
  bool remove_files_on_delete;
  bool nested_namespaces;
  bool purge_requested;
  bool location_from_namespace;
  bool use_metadata_location;
  bool describes_when_listing;
  bool encode_entire_prefix;
};

std::span<const catalog::SourceOption> IcebergOptions();
void CompleteIceberg(catalog::RemoteCall& call,
                     const duckdb::KeyValueSecret* secret,
                     catalog::Options& settings);
catalog::ObjectPtr SigningSecret(catalog::RemoteCall& call);

std::string RegionOfTables(std::string_view warehouse);

std::string WithScheme(std::string_view uri, std::string_view scheme);
std::string_view WithoutScheme(std::string_view uri) noexcept;
std::string_view WithoutSlashes(std::string_view uri) noexcept;

}  // namespace sdb::remote

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<sdb::remote::IcebergEndpoint>(
  sdb::remote::IcebergEndpoint endpoint) noexcept {
  return endpoint == sdb::remote::IcebergEndpoint::S3Tables
           ? customize_t{"s3_tables"}
           : default_tag;
}

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<sdb::remote::IcebergDelegation>(
  sdb::remote::IcebergDelegation delegation) noexcept {
  return delegation == sdb::remote::IcebergDelegation::VendedCredentials
           ? customize_t{"vended_credentials"}
           : default_tag;
}
