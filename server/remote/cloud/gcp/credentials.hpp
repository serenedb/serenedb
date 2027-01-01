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

#include "server/remote/cloud/token.hpp"

namespace irs::gcp {

inline constexpr std::string_view kScope =
  "https://www.googleapis.com/auth/cloud-platform";
inline constexpr std::string_view kTokenUri =
  "https://oauth2.googleapis.com/token";

struct ServiceAccountKey {
  std::string email;
  std::string private_key;
  std::string private_key_id;
  std::string token_uri;
};

std::shared_ptr<cloud::TokenSource> FromKey(ServiceAccountKey key,
                                            std::string_view scope = kScope,
                                            const http::Options& base = {});

std::shared_ptr<cloud::TokenSource> FromJson(std::string_view json,
                                             std::string_view scope = kScope,
                                             const http::Proxy& proxy = {});

std::shared_ptr<cloud::TokenSource> FromFile(const std::string& path,
                                             std::string_view scope = kScope,
                                             const http::Proxy& proxy = {});

std::shared_ptr<cloud::TokenSource> Default(std::string_view scope = kScope,
                                            const http::Proxy& proxy = {});

std::string DefaultCredentialsFile();

}  // namespace irs::gcp
