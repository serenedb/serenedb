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

#include <iresearch/pg/scram.hpp>
#include <iresearch/utils/static_strings.hpp>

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
    return stored.scram &&
           network::VerifyCleartextAgainstScram(*stored.scram, password);
  }
  return network::VerifyCleartext(stored, user, password);
}

bool CertificateAdmits(const pg::hba::Rule& rule, const pg::LoginPeer& peer,
                       std::string_view user) {
  if (rule.clientcert == pg::hba::ClientCert::Off) {
    return true;
  }
  const auto cert =
    peer.ssl ? pg::ReadPeerCertificate(peer.ssl) : pg::PeerCertificate{};
  return cert.verified && (rule.clientcert != pg::hba::ClientCert::VerifyFull ||
                           pg::CertificateMatches(rule, cert, user));
}

}  // namespace

AuthResult HttpAuthenticator::Authenticate(
  std::string_view authorization_header, const pg::LoginPeer& peer,
  std::string_view database, pg::hba::HostLookup& host) const {
  if (!Enabled()) {
    return LocalOnly(peer);
  }
  std::string_view header = authorization_header;
  if (TakeScheme(header, "Basic")) {
    return Basic(header, peer, database, host);
  }
  if (TakeScheme(header, "ApiKey")) {
    return ApiKey(header);
  }
  if (TakeScheme(header, "Bearer")) {
    return Bearer(header);
  }
  return {.status = HttpStatus::Unauthorized};
}

AuthResult HttpAuthenticator::Basic(std::string_view payload,
                                    const pg::LoginPeer& peer,
                                    std::string_view database,
                                    pg::hba::HostLookup& host) const {
  const auto decoded = irs::pg::Base64Decode(payload);
  if (!decoded) {
    return {.status = HttpStatus::Unauthorized};
  }
  const std::string_view pair = *decoded;
  const auto colon = pair.find(':');
  if (colon == std::string_view::npos) {
    return {.status = HttpStatus::Unauthorized};
  }
  return Password(pair.substr(0, colon), pair.substr(colon + 1), peer, database,
                  host);
}

AuthResult HttpAuthenticator::Password(std::string_view user,
                                       std::string_view password,
                                       const pg::LoginPeer& peer,
                                       std::string_view database,
                                       pg::hba::HostLookup& host) const {
  using pg::hba::Method;
  if (user.empty()) {
    return {.status = HttpStatus::Unauthorized};
  }
  const auto ruleset = pg::hba::GetHbaRuleset();
  const auto decision = pg::DecideLogin(
    *ruleset, peer, user,
    database.empty() ? irs::StaticStrings::kDefaultDatabase : database, host);
  bool checks_password = false;
  switch (decision.method) {
    case Method::Trust:
    case Method::Cert:
      break;
    case Method::Password:
    case Method::Md5:
    case Method::Scram:
      checks_password = true;
      break;
    case Method::ImplicitReject:
    case Method::Reject:
    case Method::Ident:
    case Method::Peer:
    case Method::Gss:
    case Method::Sspi:
    case Method::Pam:
    case Method::Bsd:
    case Method::Ldap:
    case Method::Radius:
    case Method::Oauth:
      return {.status = HttpStatus::Unauthorized};
  }
  const auto role = pg::ReadRoleLogin(user);
  if (!role.can_login || !CertificateAdmits(*decision.rule, peer, user)) {
    return {.status = HttpStatus::Unauthorized};
  }
  if (checks_password) {
    const auto credential = _credentials->LookupCredential(user);
    if (!credential || role.password_expired ||
        !PasswordMatches(*credential, decision.method, user, password)) {
      return {.status = HttpStatus::Unauthorized};
    }
  }
  return {.context = {.user = std::string{user}}};
}

AuthResult HttpAuthenticator::ApiKey(std::string_view payload) const {
  if (_api_keys == nullptr) {
    return {.status = HttpStatus::Unauthorized};
  }
  const auto decoded = irs::pg::Base64Decode(payload);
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
  return irs::pg::ConstantTimeEqual(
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
