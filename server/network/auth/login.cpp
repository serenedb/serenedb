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

#include "server/network/auth/login.hpp"

#include <absl/functional/function_ref.h>
#include <pwd.h>
#include <unistd.h>

#include <cerrno>
#include <span>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/log/log.hpp"
#if !defined(__APPLE__)
#include <sys/socket.h>
#endif

#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/transactions.hpp"
#include "server/storage/backup/pg_control.hpp"

namespace sdb::network::pg {

bool IsRoleMember(std::string_view member, std::string_view group) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& role = FindRole(*stored, member);
  if (!role) {
    return false;
  }
  const auto& own = FindRole(*stored, group);
  const auto& other =
    own ? own : FindRole(catalog::Builtins::Get().Version(), group);
  const auto* access = stored->Roles().Find(role->header.oid);
  return other && access && access->BelongsTo(other->header.oid);
}

std::optional<uint32_t> PeerUid(int fd) {
#if defined(__APPLE__)
  uid_t uid = 0;
  gid_t gid = 0;
  if (getpeereid(fd, &uid, &gid) != 0) {
    return std::nullopt;
  }
  return uid;
#else
  ucred credentials{};
  socklen_t length = sizeof(credentials);
  if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &credentials, &length) != 0) {
    return std::nullopt;
  }
  return credentials.uid;
#endif
}

std::string LocalUserName(uint32_t uid) {
  passwd entry{};
  passwd* found = nullptr;
  std::string buffer;
  for (size_t size = 1024; size <= size_t{1} << 20; size *= 2) {
    buffer.resize_and_overwrite(size, [](char*, size_t n) { return n; });
    const int error =
      getpwuid_r(uid, &entry, buffer.data(), buffer.size(), &found);
    if (error == ERANGE) {
      continue;
    }
    if (error == 0 && found) {
      return found->pw_name;
    }
    break;
  }
  SDB_INFO(GENERAL, "local user with ID ", uid, " does not exist");
  return {};
}

std::vector<std::string> ReloadAuthConfig() {
  std::vector<std::string> errors;
  const auto reload = [&](std::string_view setting,
                          std::string (*load)(std::string&)) {
    std::string text;
    if (auto error = load(text); !error.empty()) {
      errors.push_back(std::move(error));
      return;
    }
    irs::Runtime::Get().Config().SetOption(
      *duckdb::RuntimeConfig::GetOptionByName(setting),
      duckdb::Value{std::move(text)});
  };
  reload("hba", hba::LoadHbaFile);
  reload("sdb_ident", hba::LoadIdentFile);
  return errors;
}

bool CertificateMatches(const hba::Rule& rule, const PeerCertificate& cert,
                        std::string_view user) {
  const bool by_dn = rule.clientname == hba::ClientName::Dn;
  const std::string_view name = by_dn ? cert.dn : cert.cn;
  if (name.empty()) {
    SDB_INFO(GENERAL, "certificate authentication failed for user \"", user,
             "\": client certificate contains no user name");
    return false;
  }
  if (hba::CheckUserMap(rule.map, user, name, IsRoleMember)) {
    return true;
  }
  if (rule.method != hba::Method::Cert) {
    SDB_INFO(GENERAL,
             "certificate validation (clientcert=verify-full) failed for "
             "user \"",
             user, "\": ", by_dn ? "DN" : "CN", " mismatch");
  }
  return false;
}

hba::Decision DecideLogin(const hba::Ruleset& ruleset, const LoginPeer& peer,
                          std::string_view user, std::string_view database,
                          hba::HostLookup& host) {
  const hba::ClientInfo client{.address = peer.address,
                               .is_local = peer.is_local,
                               .is_ssl = peer.is_ssl,
                               .user = user,
                               .database = database};
  const std::span<const hba::Rule> rules = ruleset.rules;
  auto decision = hba::Decide(rules, client, host, IsRoleMember);
  if (decision.method == hba::Method::Trust &&
      decision.rule->line_number == 0 &&
      hba::Decide(rules.subspan(decision.rule - rules.data() + 1), client, host,
                  IsRoleMember)
          .method != hba::Method::Trust) {
    if (const auto credential = CredentialOf(user)) {
      decision.method =
        credential->scram ? hba::Method::Scram : hba::Method::Md5;
    }
  }
  return decision;
}

namespace {

const hba::Rule* FirstRule(const hba::Ruleset& ruleset, const LoginPeer& peer,
                           std::string_view database, hba::HostLookup& host,
                           absl::FunctionRef<bool(const hba::Rule&)> wanted) {
  const hba::ClientInfo client{.address = peer.address,
                               .is_local = peer.is_local,
                               .is_ssl = peer.is_ssl,
                               .database = database};
  return hba::FirstRule(ruleset.rules, client, host, IsRoleMember, wanted);
}

}  // namespace

const hba::Rule* TokenRule(const hba::Ruleset& ruleset, const LoginPeer& peer,
                           std::string_view database, hba::HostLookup& host) {
  return FirstRule(ruleset, peer, database, host, [](const hba::Rule& rule) {
    return rule.method == hba::Method::Oauth || rule.method == hba::Method::Jwt;
  });
}

std::string CertRole(const hba::Ruleset& ruleset, const LoginPeer& peer,
                     std::string_view database, hba::HostLookup& host) {
  if (!peer.ssl) {
    return {};
  }
  const auto cert = ReadPeerCertificate(peer.ssl);
  const auto* rule = cert.verified
                       ? FirstRule(ruleset, peer, database, host,
                                   [](const hba::Rule& r) {
                                     return r.method == hba::Method::Cert;
                                   })
                       : nullptr;
  if (!rule) {
    return {};
  }
  const std::string_view name =
    rule->clientname == hba::ClientName::Dn ? cert.dn : cert.cn;
  return name.empty() ? std::string{} : hba::MapRole(rule->map, name);
}

std::string TokenRole(const hba::Ruleset& ruleset, const LoginPeer& peer,
                      std::string_view database, hba::HostLookup& host,
                      std::string_view token) {
  const auto* rule = TokenRule(ruleset, peer, database, host);
  if (!rule) {
    return {};
  }
  for (const auto& identity : UnverifiedIdentities(
         token, rule->method == hba::Method::Jwt ? rule->jwt.matching_claim_key
                                                 : std::string_view{"sub"})) {
    if (auto role = hba::MapRole(rule->map, identity); !role.empty()) {
      return role;
    }
  }
  return {};
}

RoleLogin ReadRoleLogin(std::string_view user) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& role = FindRole(*stored, user);
  if (!role) {
    return {};
  }
  const auto& definition = role->As<catalog::RoleDefinition>();
  RoleLogin login{
    .oid = role->header.oid,
    .can_login = Has(definition.options, catalog::RoleOption::Login),
  };
  if (definition.valid_until) {
    login.valid_until = definition.valid_until->value;
    login.password_expired =
      duckdb::Timestamp::GetCurrentTimestamp().value >= login.valid_until;
  }
  return login;
}

std::optional<Credential> CredentialOf(std::string_view user) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto& role = FindRole(*stored, user);
  if (!role) {
    return std::nullopt;
  }
  const auto& password = role->As<catalog::RoleDefinition>().password;
  if (auto verifier = ParseScramVerifier(password)) {
    return Credential{.scram = std::move(verifier)};
  }
  if (IsMd5Verifier(password)) {
    return Credential{.md5 = password};
  }
  return std::nullopt;
}

irs::pg::ScramVerifier MockScram(std::string_view user) {
  return MockScramVerifier(user,
                           backup::PositionSource::Instance().GetMockNonce());
}

LoginMark::LoginMark()
  : _rules{gPublishedRules.load(std::memory_order_acquire)},
    _commit{catalog::Transactions::Get().CatalogCommit()},
    _stored{catalog::Transactions::Get().Published()} {}

void LoginMark::Keep(catalog::Oid role) {
  _role = _stored->Find(role);
  _roles = _stored->SharedRoles();
  _stored.reset();
}

bool LoginMark::IsCurrent() {
  if (!_role || _rules != gPublishedRules.load(std::memory_order_acquire)) {
    return false;
  }
  const auto& transactions = catalog::Transactions::Get();
  const auto commit = transactions.CatalogCommit();
  if (commit == _commit) {
    return true;
  }
  const auto stored = transactions.Published();
  if (stored->Find(_role->header.oid) != _role ||
      stored->SharedRoles() != _roles) {
    return false;
  }
  _commit = commit;
  return true;
}

}  // namespace sdb::network::pg
