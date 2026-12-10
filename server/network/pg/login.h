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
#include <iresearch/utils/system_compiler.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/task.hpp>

#include "network/pg/hba.h"
#include "network/pg/ident_map.h"
#include "network/pg/tls_peer.h"
#include "server/utils/asio_ns.h"

namespace sdb::network::pg {

struct LoginPeer {
  asio_ns::ip::address address;
  bool is_local = false;
  bool is_ssl = false;
  SSL* ssl = nullptr;
};

bool IsRoleMember(std::string_view member, std::string_view group);

std::optional<uint32_t> PeerUid(int fd);

std::string LocalUserName(uint32_t uid);

std::vector<std::string> ReloadAuthConfig();

bool CertificateMatches(const hba::Rule& rule, const PeerCertificate& cert,
                        std::string_view user);

hba::Decision DecideLogin(const hba::Ruleset& ruleset, const LoginPeer& peer,
                          std::string_view user, std::string_view database,
                          hba::HostLookup& host);

struct RoleLogin {
  uint64_t oid = 0;
  bool can_login = false;
  bool password_expired = false;
};

RoleLogin ReadRoleLogin(std::string_view user);

enum class LoginStatus : uint8_t {
  kOk,
  kNoRule,
  kRejected,
  kNoCertificateStore,
  kNoCertificate,
  kFailed,
  kAnswered,
};

struct LoginResult {
  LoginStatus status = LoginStatus::kFailed;
  std::string system_user;
};

template<typename Secrets, typename Services>
yaclib::Task<LoginResult> Login(const hba::Decision& decision,
                                const LoginPeer& peer, std::string_view user,
                                Secrets& secrets, Services& services) {
  using hba::Method;
  const auto method = decision.method;
  if (method == Method::ImplicitReject) {
    co_return LoginResult{.status = LoginStatus::kNoRule};
  }
  if (method == Method::Reject) {
    co_return LoginResult{.status = LoginStatus::kRejected};
  }
  const auto& rule = *decision.rule;
  PeerCertificate cert;
  if (rule.clientcert != hba::ClientCert::Off) {
    if (!peer.ssl || !VerifiesClientCertificates(peer.ssl)) {
      co_return LoginResult{.status = LoginStatus::kNoCertificateStore};
    }
    cert = ReadPeerCertificate(peer.ssl);
    if (!cert.verified) {
      co_return LoginResult{.status = LoginStatus::kNoCertificate};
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
      const auto password = co_await secrets.Password();
      if (!password) {
        status = LoginStatus::kAnswered;
        break;
      }
      if (!password->empty()) {
        authn_id = co_await services.Ldap(rule.ldap, user, *password);
      }
      status = verdict(!authn_id.empty());
      break;
    }
    case Method::Radius: {
      const auto password = co_await secrets.Password();
      if (!password) {
        status = LoginStatus::kAnswered;
        break;
      }
      status = verdict(!password->empty() &&
                       co_await services.Radius(rule.radius, user, *password));
      authn_id = user;
      break;
    }
    case Method::Cert:
      authn_id = cert.dn;
      break;
    case Method::Oauth: {
      const auto token = co_await secrets.Token();
      if (!token) {
        status = LoginStatus::kAnswered;
        break;
      }
      authn_id = co_await services.Oauth(rule.oauth, *token);
      status = mapped(authn_id);
      if (status == LoginStatus::kFailed &&
          !co_await secrets.RefuseToken(rule.oauth)) {
        status = LoginStatus::kAnswered;
      }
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
    co_return LoginResult{.status = status};
  }
  co_return LoginResult{
    .status = LoginStatus::kOk,
    .system_user = authn_id.empty()
                     ? std::string{}
                     : absl::StrCat(hba::MethodName(method), ":", authn_id),
  };
}

}  // namespace sdb::network::pg
