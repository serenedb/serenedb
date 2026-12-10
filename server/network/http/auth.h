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
#include <iresearch/utils/static_strings.hpp>
#include <string>
#include <string_view>
#include <yaclib/coro/task.hpp>

#include "network/credentials.h"
#include "network/http/common.h"
#include "network/pg/hba.h"
#include "network/pg/login.h"

namespace sdb::network::http {

struct AuthContext {
  std::string user;
  std::string system_user;
  uint64_t role = 0;

  bool operator==(const AuthContext&) const = default;
};

struct AuthResult {
  // None = authenticated (context valid); otherwise the HTTP status to return
  // (401 with WWW-Authenticate).
  HttpStatus status = HttpStatus::None;
  AuthContext context;
};

class HeaderSecrets {
 public:
  HeaderSecrets(const CredentialProvider& credentials, std::string_view user,
                std::string_view password)
    : _credentials{credentials}, _user{user}, _password{password} {}

  yaclib::Task<pg::LoginStatus> Password(std::string& password) {
    password = _password;
    co_return pg::LoginStatus::kOk;
  }

  yaclib::Task<pg::LoginStatus> Prove(pg::hba::Method method, bool doomed);

  yaclib::Task<pg::LoginStatus> Token(std::string& token) {
    token = _password;
    co_return pg::LoginStatus::kOk;
  }

  yaclib::Task<pg::LoginStatus> RefuseToken(const pg::hba::OauthOptions&) {
    co_return pg::LoginStatus::kFailed;
  }

 private:
  const CredentialProvider& _credentials;
  std::string_view _user;
  std::string_view _password;
};

std::string DecodeAuthorization(std::string_view authorization);

template<typename Session>
yaclib::Task<AuthResult> Authenticate(const CredentialProvider* credentials,
                                      std::string_view authorization,
                                      const pg::LoginPeer& peer,
                                      std::string_view database,
                                      pg::hba::HostLookup& host,
                                      Session& session) {
  const AuthResult refused{.status = HttpStatus::Unauthorized};
  if (!credentials) {
    co_return peer.address.is_loopback() ? AuthResult{} : refused;
  }
  const auto decoded = DecodeAuthorization(authorization);
  const std::string_view pair = decoded;
  const auto colon = pair.find(':');
  if (colon == 0 || colon == std::string_view::npos) {
    co_return refused;
  }
  const auto user = pair.substr(0, colon);
  const auto ruleset = pg::hba::GetHbaRuleset();
  const auto decision = pg::DecideLogin(
    *ruleset, peer, user,
    database.empty() ? irs::StaticStrings::kDefaultDatabase : database, host);
  HeaderSecrets secrets{*credentials, user, pair.substr(colon + 1)};
  auto result = co_await pg::Login(decision, peer, user, secrets, session);
  const auto role = pg::ReadRoleLogin(user);
  if (result.status != pg::LoginStatus::kOk || !role.can_login) {
    co_return refused;
  }
  co_return AuthResult{
    .context = {.user = std::string{user},
                .system_user = std::move(result.system_user),
                .role = role.oid},
  };
}

}  // namespace sdb::network::http
