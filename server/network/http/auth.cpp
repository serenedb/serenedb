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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <iresearch/utils/static_strings.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>

#include "network/http/common.h"
#include "network/pg/ident_map.h"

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
    return stored.scram &&
           network::VerifyCleartextAgainstScram(*stored.scram, password);
  }
  return network::VerifyCleartext(stored, user, password);
}

bool CertificateAdmits(const pg::hba::Rule& rule,
                       const pg::PeerCertificate& cert, std::string_view user) {
  return rule.clientcert == pg::hba::ClientCert::Off ||
         (cert.verified &&
          (rule.clientcert != pg::hba::ClientCert::VerifyFull ||
           pg::CertificateMatches(rule, cert, user)));
}

}  // namespace

yaclib::Task<AuthResult> HttpAuthenticator::Authenticate(
  std::string_view authorization_header, const pg::LoginPeer& peer,
  std::string_view database, pg::hba::HostLookup& host,
  LoginServices& services) const {
  if (!Enabled()) {
    co_return LocalOnly(peer);
  }
  std::string_view header = authorization_header;
  if (TakeScheme(header, "Basic")) {
    co_return co_await Basic(header, peer, database, host, services);
  }
  if (TakeScheme(header, "ApiKey")) {
    co_return ApiKey(header);
  }
  if (TakeScheme(header, "Bearer")) {
    co_return Bearer(header);
  }
  co_return AuthResult{.status = HttpStatus::Unauthorized};
}

yaclib::Task<AuthResult> HttpAuthenticator::Basic(
  std::string_view payload, const pg::LoginPeer& peer,
  std::string_view database, pg::hba::HostLookup& host,
  LoginServices& services) const {
  const auto decoded = network::Base64Decode(payload);
  if (!decoded) {
    co_return AuthResult{.status = HttpStatus::Unauthorized};
  }
  const std::string_view pair = *decoded;
  const auto colon = pair.find(':');
  if (colon == std::string_view::npos) {
    co_return AuthResult{.status = HttpStatus::Unauthorized};
  }
  co_return co_await Password(pair.substr(0, colon), pair.substr(colon + 1),
                              peer, database, host, services);
}

yaclib::Task<AuthResult> HttpAuthenticator::Password(
  std::string_view user, std::string_view password, const pg::LoginPeer& peer,
  std::string_view database, pg::hba::HostLookup& host,
  LoginServices& services) const {
  using pg::hba::Method;
  const AuthResult refused{.status = HttpStatus::Unauthorized};
  if (user.empty()) {
    co_return refused;
  }
  const auto ruleset = pg::hba::GetHbaRuleset();
  const auto decision = pg::DecideLogin(
    *ruleset, peer, user,
    database.empty() ? irs::StaticStrings::kDefaultDatabase : database, host);
  const auto method = decision.method;
  if (method == Method::ImplicitReject || method == Method::Reject) {
    co_return refused;
  }
  const auto& rule = *decision.rule;
  const auto role = pg::ReadRoleLogin(user);
  const auto cert = rule.clientcert != pg::hba::ClientCert::Off && peer.ssl
                      ? pg::ReadPeerCertificate(peer.ssl)
                      : pg::PeerCertificate{};
  if (!role.can_login || !CertificateAdmits(rule, cert, user)) {
    co_return refused;
  }
  const auto mapped = [&](std::string_view identity) {
    return !identity.empty() &&
           pg::hba::CheckUserMap(rule.map, user, identity, pg::IsRoleMember);
  };
  std::string authn_id;
  switch (method) {
    case Method::Trust:
      break;
    case Method::Cert:
      authn_id = cert.dn;
      break;
    case Method::Password:
    case Method::Md5:
    case Method::Scram: {
      const auto credential = _credentials->LookupCredential(user);
      if (!credential || role.password_expired ||
          !PasswordMatches(*credential, method, user, password)) {
        co_return refused;
      }
      authn_id = user;
      break;
    }
    case Method::Ldap:
      if (!password.empty()) {
        authn_id = co_await services.Ldap(rule.ldap, user, password);
      }
      if (authn_id.empty()) {
        co_return refused;
      }
      break;
    case Method::Radius:
      if (password.empty() ||
          !co_await services.Radius(rule.radius, user, password)) {
        co_return refused;
      }
      authn_id = user;
      break;
    case Method::Ident:
      authn_id = co_await services.Ident();
      if (!mapped(authn_id)) {
        co_return refused;
      }
      break;
    case Method::Oauth:
      authn_id = co_await services.Oauth(rule.oauth, password);
      if (!mapped(authn_id)) {
        co_return refused;
      }
      break;
    case Method::ImplicitReject:
    case Method::Reject:
    case Method::Peer:
    case Method::Gss:
    case Method::Sspi:
    case Method::Pam:
    case Method::Bsd:
      SDB_UNREACHABLE();
  }
  co_return AuthResult{
    .context = {.user = std::string{user},
                .system_user =
                  authn_id.empty()
                    ? std::string{}
                    : absl::StrCat(pg::hba::MethodName(method), ":", authn_id)},
  };
}

AuthResult HttpAuthenticator::ApiKey(std::string_view payload) const {
  if (_api_keys == nullptr) {
    return {.status = HttpStatus::Unauthorized};
  }
  const auto decoded = network::Base64Decode(payload);
  if (!decoded) {
    return {.status = HttpStatus::Unauthorized};
  }
  const std::string_view pair = *decoded;
  const auto colon = pair.find(':');
  if (colon == std::string_view::npos) {
    return {.status = HttpStatus::Unauthorized};
  }
  auto context =
    _api_keys->Validate(pair.substr(0, colon), pair.substr(colon + 1));
  if (!context) {
    return {.status = HttpStatus::Unauthorized};
  }
  return {.context = std::move(*context)};
}

AuthResult HttpAuthenticator::Bearer(std::string_view payload) const {
  if (_bearer == nullptr) {
    return {.status = HttpStatus::Unauthorized};
  }
  auto context = _bearer->Validate(payload);
  if (!context) {
    return {.status = HttpStatus::Unauthorized};
  }
  return {.context = std::move(*context)};
}

namespace {

bool SecureEquals(std::string_view a, std::string_view b) {
  // Content compare is constant time; length short-circuits (same as the
  // Basic-password path) so the secret length can leak via timing -- fine
  // for a static flag credential.
  return network::ConstantTimeEqual(
    {reinterpret_cast<const uint8_t*>(a.data()), a.size()},
    {reinterpret_cast<const uint8_t*>(b.data()), b.size()});
}

}  // namespace

std::optional<AuthContext> FlagApiKeyValidator::Validate(
  std::string_view id, std::string_view key) const {
  // Evaluate both halves (no &&-short-circuit) so a right id + wrong key
  // takes the same time as a wrong id.
  const bool id_ok = SecureEquals(id, _id);
  const bool key_ok = SecureEquals(key, _key);
  if (id_ok && key_ok) {
    return AuthContext{.user = std::string{irs::StaticStrings::kDefaultUser}};
  }
  return std::nullopt;
}

std::optional<AuthContext> FlagBearerValidator::Validate(
  std::string_view token) const {
  if (SecureEquals(token, _token)) {
    return AuthContext{.user = std::string{irs::StaticStrings::kDefaultUser}};
  }
  return std::nullopt;
}

}  // namespace sdb::network::http
