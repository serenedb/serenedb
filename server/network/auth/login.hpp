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

#include <absl/strings/str_cat.h>
#include <openssl/ssl.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/task.hpp>

#include "iresearch/utils/debug/unreachable.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/version.hpp"
#include "server/network/auth/credentials.hpp"
#include "server/network/auth/hba.hpp"
#include "server/network/auth/ident_map.hpp"
#include "server/network/auth/oauth.hpp"
#include "server/network/auth/tls_peer.hpp"
#include "server/network/io/asio_ns.hpp"

namespace sdb::network::pg {

struct LoginPeer {
  asio_ns::ip::address address;
  bool is_local = false;
  bool is_ssl = false;
  SSL* ssl = nullptr;
};

bool IsRoleMember(std::string_view member, std::string_view group);

std::vector<std::string> ReloadAuthConfig();

bool CertificateMatches(const hba::Rule& rule, const PeerCertificate& cert,
                        std::string_view user);

hba::Decision DecideLogin(const hba::Ruleset& ruleset, const LoginPeer& peer,
                          std::string_view user, std::string_view database,
                          hba::HostLookup& host);

struct RoleLogin {
  catalog::Oid oid = 0;
  bool can_login = false;
  bool password_expired = false;
  int64_t valid_until = std::numeric_limits<int64_t>::max();
};

RoleLogin ReadRoleLogin(std::string_view user);

std::optional<Credential> CredentialOf(std::string_view user);

irs::pg::ScramVerifier MockScram(std::string_view user);

bool PasswordMatches(hba::Method method, std::string_view user,
                     std::string_view password);

class LoginMark final {
 public:
  LoginMark();

  void Keep(catalog::Oid role);
  bool IsCurrent();

 private:
  uint64_t _rules;
  catalog::Tick _commit;
  catalog::VersionPtr _stored;
  catalog::ObjectPtr _role;
  std::shared_ptr<const catalog::RoleGraph> _roles;
};

enum class LoginStatus : uint8_t {
  kOk,
  kNoRule,
  kRejected,
  kNoCertificateStore,
  kNoCertificate,
  kFailed,
  kClosed,
};

struct LoginResult {
  LoginStatus status = LoginStatus::kFailed;
  hba::Method method = hba::Method::ImplicitReject;
  std::string system_user;
  int64_t expires = std::numeric_limits<int64_t>::max();
  std::string claims;
};

const hba::Rule* TokenRule(const hba::Ruleset& ruleset, const LoginPeer& peer,
                           std::string_view database, hba::HostLookup& host);

std::string TokenRole(const hba::Ruleset& ruleset, const LoginPeer& peer,
                      std::string_view database, hba::HostLookup& host,
                      std::string_view token);

std::string CertRole(const hba::Ruleset& ruleset, const LoginPeer& peer,
                     std::string_view database, hba::HostLookup& host);

template<typename Secrets, typename Services>
yaclib::Task<LoginResult> Login(const LoginPeer& peer, std::string_view user,
                                std::string_view database,
                                hba::HostLookup& host, Secrets& secrets,
                                Services& services) {
  using hba::Method;
  const auto ruleset = hba::GetHbaRuleset();
  const auto decide = [&] {
    return DecideLogin(*ruleset, peer, user, database, host);
  };
  const auto decision = ruleset->resolves_host && !peer.is_local
                          ? co_await services.Offload(decide)
                          : decide();
  const auto method = decision.method;
  if (method == Method::ImplicitReject) {
    co_return LoginResult{.status = LoginStatus::kNoRule, .method = method};
  }
  if (method == Method::Reject) {
    co_return LoginResult{.status = LoginStatus::kRejected, .method = method};
  }
  const auto& rule = *decision.rule;
  PeerCertificate cert;
  if (rule.clientcert != hba::ClientCert::Off) {
    if (!peer.ssl || !VerifiesClientCertificates(peer.ssl)) {
      co_return LoginResult{.status = LoginStatus::kNoCertificateStore,
                            .method = method};
    }
    cert = ReadPeerCertificate(peer.ssl);
    if (!cert.verified) {
      co_return LoginResult{.status = LoginStatus::kNoCertificate,
                            .method = method};
    }
  }
  const bool certificate_matches =
    rule.clientcert != hba::ClientCert::VerifyFull ||
    CertificateMatches(rule, cert, user);
  const auto verdict = [](bool ok) {
    return ok ? LoginStatus::kOk : LoginStatus::kFailed;
  };
  const auto mapped = [&](std::string_view identity) {
    return verdict(!identity.empty() &&
                   hba::CheckUserMap(rule.map, user, identity, IsRoleMember));
  };
  std::string authn_id;
  VerifiedToken verified;
  const auto mapped_any = [&] {
    for (const auto& identity : verified.identities) {
      if (hba::CheckUserMap(rule.map, user, identity, IsRoleMember)) {
        authn_id = identity;
        return LoginStatus::kOk;
      }
    }
    return LoginStatus::kFailed;
  };
  auto status = LoginStatus::kOk;
  switch (method) {
    case Method::Trust:
      break;
    case Method::Password:
    case Method::Md5:
    case Method::Scram: {
      const bool doomed =
        !certificate_matches || ReadRoleLogin(user).password_expired;
      status = co_await secrets.Prove(method, doomed);
      if (doomed && status == LoginStatus::kOk) {
        status = LoginStatus::kFailed;
      }
      authn_id = user;
      break;
    }
    case Method::Peer:
      authn_id = co_await services.PeerName();
      status = mapped(authn_id);
      break;
    case Method::Ident:
      authn_id = co_await services.Ident();
      status = mapped(authn_id);
      break;
    case Method::Ldap: {
      std::string password;
      status = co_await secrets.Password(password);
      if (status != LoginStatus::kOk) {
        break;
      }
      if (!password.empty()) {
        authn_id = co_await services.Ldap(rule.ldap, user, password);
      }
      status = verdict(!authn_id.empty());
      break;
    }
    case Method::Radius: {
      std::string password;
      status = co_await secrets.Password(password);
      if (status != LoginStatus::kOk) {
        break;
      }
      status = verdict(!password.empty() &&
                       co_await services.Radius(rule.radius, user, password));
      authn_id = user;
      break;
    }
    case Method::Cert:
      authn_id = cert.dn;
      break;
    case Method::Oauth: {
      std::string token;
      status = co_await secrets.Token(token);
      if (status != LoginStatus::kOk) {
        break;
      }
      verified = co_await services.Offload(
        [&] { return ValidateBearer(rule.oauth, token); });
      status = mapped_any();
      if (status == LoginStatus::kFailed) {
        status = co_await secrets.RefuseToken(rule.oauth);
      }
      break;
    }
    case Method::Jwt: {
      std::string token;
      status = co_await secrets.Password(token);
      if (status != LoginStatus::kOk) {
        break;
      }
      if (!token.empty()) {
        verified = co_await services.Offload(
          [&] { return ValidateJwt(rule.jwt, token); });
      }
      status = mapped_any();
      break;
    }
    case Method::ImplicitReject:
    case Method::Reject:
    case Method::Gss:
    case Method::Sspi:
    case Method::Pam:
    case Method::Bsd:
      SDB_UNREACHABLE();
  }
  if (status == LoginStatus::kOk && !certificate_matches) {
    status = LoginStatus::kFailed;
  }
  if (status != LoginStatus::kOk) {
    co_return LoginResult{.status = status, .method = method};
  }
  const bool token = !verified.identities.empty();
  co_return LoginResult{
    .status = LoginStatus::kOk,
    .method = method,
    .system_user = authn_id.empty()
                     ? std::string{}
                     : absl::StrCat(hba::MethodName(method), ":", authn_id),
    .expires = token ? verified.expires : std::numeric_limits<int64_t>::max(),
    .claims = std::move(verified.claims),
  };
}

}  // namespace sdb::network::pg
