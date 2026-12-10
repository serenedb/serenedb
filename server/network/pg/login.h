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

#include <openssl/ssl.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "network/pg/hba.h"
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

class LoginSecrets {
 public:
  virtual ~LoginSecrets() = default;
  virtual yaclib::Task<std::optional<std::string>> Password() = 0;
  virtual yaclib::Task<std::optional<bool>> Prove(hba::Method method,
                                                  bool doomed) = 0;
  virtual yaclib::Task<std::optional<std::string>> Token() = 0;
  virtual yaclib::Task<bool> RefuseToken(const hba::OauthOptions& options) = 0;
};

class LoginServices {
 public:
  virtual ~LoginServices() = default;
  virtual yaclib::Task<std::string> Ldap(const hba::LdapOptions& options,
                                         std::string_view user,
                                         std::string_view password) = 0;
  virtual yaclib::Task<bool> Radius(const hba::RadiusOptions& options,
                                    std::string_view user,
                                    std::string_view password) = 0;
  virtual yaclib::Task<std::string> Ident() = 0;
  virtual yaclib::Task<std::string> PeerName() = 0;
  virtual yaclib::Task<std::string> Oauth(const hba::OauthOptions& options,
                                          std::string_view token) = 0;
};

yaclib::Task<LoginResult> Login(const hba::Decision& decision,
                                const LoginPeer& peer, std::string_view user,
                                LoginSecrets& secrets, LoginServices& services);

}  // namespace sdb::network::pg
