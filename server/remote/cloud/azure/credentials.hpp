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

namespace irs::azure {

inline constexpr std::string_view kStorageScope =
  "https://storage.azure.com/.default";

struct Identity {
  std::string client_id;
  std::string object_id;
  std::string resource_id;
};

std::shared_ptr<cloud::TokenSource> ClientSecret(std::string_view tenant,
                                                 std::string_view client,
                                                 std::string_view secret,
                                                 const http::Proxy& proxy = {});

std::shared_ptr<cloud::TokenSource> ClientCertificate(
  std::string_view tenant, std::string_view client, std::string_view path,
  const http::Proxy& proxy = {});

std::shared_ptr<cloud::TokenSource> Managed(const Identity& identity);

std::shared_ptr<cloud::TokenSource> Chain(std::string_view chain,
                                          const http::Proxy& proxy = {});

}  // namespace irs::azure
