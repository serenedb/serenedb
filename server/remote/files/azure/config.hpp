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
#include <string>
#include <string_view>

#include "iresearch/io/files/opener.hpp"
#include "server/network/http/client.hpp"
#include "server/remote/cloud/token.hpp"

namespace irs::httpfs::azure {

inline constexpr std::string_view kPrefixes[] = {
  "azure://",
  "az://",
  "abfss://",
  "abfs://",
};

enum class Service : uint8_t {
  Blob,
  Dfs,
};

struct Url {
  bool qualified = false;
  std::string prefix;
  std::string account;
  std::string endpoint;
  std::string container;
  std::string path;

  static Url Parse(std::string_view url);
  std::string Root() const;
};

enum class AuthKind : uint8_t {
  Anonymous,
  SharedKey,
  Sas,
  Bearer,
};

struct Config {
  std::string base;
  std::string account;
  AuthKind auth = AuthKind::Anonymous;
  bool refreshed = false;
  std::string key;
  std::string sas;
  std::string bearer;
  std::shared_ptr<cloud::TokenSource> tokens;
  http::Options options;

  bool SameAuth(const Config& other) const noexcept;
};

struct ConnectionString {
  std::string account;
  std::string key;
  std::string sas;
  std::string blob;
  std::string dfs;

  static ConnectionString Parse(std::string_view text);
};

Config Resolve(duckdb::optional_ptr<duckdb::FileOpener> opener,
               const std::string& path, const Url& url, Service service);

std::string Sign(std::string_view key, std::string_view text);

}  // namespace irs::httpfs::azure
