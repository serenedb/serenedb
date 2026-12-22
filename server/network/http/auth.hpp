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
#include <limits>
#include <string>
#include <string_view>
#include <yaclib/coro/task.hpp>

#include "server/network/credentials.hpp"
#include "server/network/http/common.hpp"
#include "server/network/http/request.hpp"
#include "server/network/pg/auth/hba.hpp"
#include "server/network/pg/auth/login.hpp"

namespace sdb::network::http {

struct AuthContext {
  std::string user;
  std::string system_user;
  uint64_t role = 0;
  std::string claims;

  bool operator==(const AuthContext&) const = default;
};

struct AuthResult {
  // None = authenticated (context valid); otherwise the HTTP status to return
  // (401 with WWW-Authenticate).
  HttpStatus status = HttpStatus::None;
  AuthContext context;
  int64_t valid_until = std::numeric_limits<int64_t>::max();
};

class HeaderSecrets {
 public:
  explicit HeaderSecrets(const CredentialProvider& credentials,
                         std::string_view user, std::string_view password)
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

std::string_view BareBearerToken(std::string_view authorization);

inline constexpr std::string_view kUnauthorizedBody =
  R"({"error":"unauthorized"})";
inline constexpr std::string_view kBasicChallenge =
  "WWW-Authenticate: Basic realm=\"serenedb\"\r\n";

struct Refusal {
  HttpStatus status = HttpStatus::Unauthorized;
  std::string body;
  std::string headers;
};

Refusal Refuse(const pg::hba::Rule& token_rule, const HttpRequest& request,
               bool https);

template<typename Session>
yaclib::Task<AuthResult> Authenticate(
  const CredentialProvider* credentials, std::string_view authorization,
  std::string_view anonymous_role, const pg::LoginPeer& peer,
  std::string_view database, pg::hba::HostLookup& host, Session& session) {
  const AuthResult refused{.status = HttpStatus::Unauthorized};
  if (!credentials) {
    co_return peer.address.is_loopback() ? AuthResult{} : refused;
  }
  std::string decoded;
  std::string derived_role;
  std::string_view user;
  std::string_view secret;
  const auto token = BareBearerToken(authorization);
  if (!token.empty() || authorization.empty()) {
    if (!token.empty() || peer.ssl) {
      const auto ruleset = pg::hba::GetHbaRuleset();
      const auto pick = [&] {
        return token.empty()
                 ? pg::CertRole(*ruleset, peer, database, host)
                 : pg::TokenRole(*ruleset, peer, database, host, token);
      };
      derived_role = ruleset->resolves_host && !peer.is_local
                       ? co_await session.Offload(pick)
                       : pick();
    }
    user = derived_role.empty() && token.empty()
             ? anonymous_role
             : std::string_view{derived_role};
    secret = token;
  } else {
    decoded = DecodeAuthorization(authorization);
    const std::string_view pair = decoded;
    const auto colon = pair.find(':');
    if (colon != std::string_view::npos) {
      user = pair.substr(0, colon);
      secret = pair.substr(colon + 1);
    }
  }
  if (user.empty()) {
    co_return refused;
  }
  HeaderSecrets secrets{*credentials, user, secret};
  auto result =
    co_await pg::Login(peer, user, database, host, secrets, session);
  const auto role = pg::ReadRoleLogin(user);
  if (result.status != pg::LoginStatus::kOk || !role.can_login) {
    co_return refused;
  }
  const bool password = result.method == pg::hba::Method::Password ||
                        result.method == pg::hba::Method::Md5 ||
                        result.method == pg::hba::Method::Scram;
  co_return AuthResult{
    .context = {.user = std::string{user},
                .system_user = std::move(result.system_user),
                .role = role.oid,
                .claims = std::move(result.claims)},
    .valid_until = password ? role.valid_until : result.expires,
  };
}

}  // namespace sdb::network::http
