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

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "server/network/pg/auth/hba.hpp"

namespace sdb::network::pg {

struct VerifiedToken {
  std::vector<std::string> identities;
  int64_t expires = 0;
  std::string claims;
};

std::chrono::seconds KeySetLifetime(
  std::optional<std::string_view> cache_control);

std::string_view ParseOauthBearer(std::string_view message);

std::string_view BearerToken(std::string_view header);

std::string OauthErrorChallenge(const hba::OauthOptions& options);

VerifiedToken ValidateBearer(const hba::OauthOptions& options,
                             std::string_view token);

VerifiedToken ValidateJwt(const hba::JwtOptions& options,
                          std::string_view token);

std::vector<std::string> UnverifiedIdentities(std::string_view token,
                                              std::string_view claim);

void StopKeySetRefreshes();

}  // namespace sdb::network::pg
