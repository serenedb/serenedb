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

#include "network/http/auth.h"

#include <absl/strings/match.h>

#include <iresearch/utils/static_strings.hpp>
#include <optional>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>

#include "network/http/common.h"

namespace sdb::network::http {
namespace {

// "Basic dXNlcjpwYXNz" -> scheme + payload; scheme match is case-insensitive
// (RFC 9110 11.1), payload keeps its exact bytes.
bool TakeScheme(std::string_view& header, std::string_view scheme) {
  if (header.size() <= scheme.size() ||
      !absl::EqualsIgnoreCase(header.substr(0, scheme.size()), scheme) ||
      header[scheme.size()] != ' ') {
    return false;
  }
  header.remove_prefix(scheme.size() + 1);
  while (header.starts_with(' ')) {
    header.remove_prefix(1);
  }
  return true;
}

AuthResult LocalOnly(const pg::LoginPeer& peer) {
  return peer.address.is_loopback()
           ? AuthResult{}
           : AuthResult{.status = HttpStatus::Unauthorized};
}

bool PasswordMatches(const Credential& stored, pg::hba::Method method,
                     std::string_view user, std::string_view password) {
  if (method == pg::hba::Method::Scram) {
    return stored.scram && VerifyCleartextAgainstScram(*stored.scram, password);
  }
  return VerifyCleartext(stored, user, password);
}

class HeaderSecrets final : public pg::LoginSecrets {
 public:
  HeaderSecrets(const CredentialProvider& credentials, std::string_view user,
                std::string_view password)
    : _credentials{credentials}, _user{user}, _password{password} {}

  yaclib::Task<std::optional<std::string>> Password() final {
    co_return std::string{_password};
  }

  yaclib::Task<pg::LoginStatus> Prove(pg::hba::Method method,
                                      bool doomed) final {
    const auto credential = _credentials.LookupCredential(_user).value_or(
      Credential{.scram = _credentials.MockScram(_user)});
    const bool ok =
      !doomed && PasswordMatches(credential, method, _user, _password);
    co_return ok ? pg::LoginStatus::kOk : pg::LoginStatus::kFailed;
  }

  yaclib::Task<std::optional<std::string>> Token() final {
    co_return std::string{_password};
  }

  yaclib::Task<bool> RefuseToken(const pg::hba::OauthOptions&) final {
    co_return true;
  }

 private:
  const CredentialProvider& _credentials;
  std::string_view _user;
  std::string_view _password;
};

}  // namespace

yaclib::Task<AuthResult> HttpAuthenticator::Authenticate(
  std::string_view authorization_header, const pg::LoginPeer& peer,
  std::string_view database, pg::hba::HostLookup& host,
  pg::LoginServices& services) const {
  if (!Enabled()) {
    co_return LocalOnly(peer);
  }
  const AuthResult refused{.status = HttpStatus::Unauthorized};
  std::string_view header = authorization_header;
  if (!TakeScheme(header, "Basic") && !TakeScheme(header, "ApiKey") &&
      !TakeScheme(header, "Bearer")) {
    co_return refused;
  }
  const auto decoded = Base64Decode(header);
  if (!decoded) {
    co_return refused;
  }
  const std::string_view credentials = *decoded;
  const auto colon = credentials.find(':');
  if (colon == std::string_view::npos) {
    co_return refused;
  }
  const auto user = credentials.substr(0, colon);
  if (user.empty()) {
    co_return refused;
  }
  const auto ruleset = pg::hba::GetHbaRuleset();
  const auto decision = pg::DecideLogin(
    *ruleset, peer, user,
    database.empty() ? irs::StaticStrings::kDefaultDatabase : database, host);
  HeaderSecrets secrets{*_credentials, user, credentials.substr(colon + 1)};
  auto result = co_await pg::Login(decision, peer, user, secrets, services);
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
