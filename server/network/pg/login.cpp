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

#include "network/pg/login.h"

#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <iresearch/catalog/catalog_entry/role_entry.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <span>
#if defined(__APPLE__)
#include <pwd.h>
#include <unistd.h>

#include <array>
#else
#include <sys/socket.h>
#endif

#include "catalog/cluster.h"
#include "network/credentials.h"
#include "network/pg/ident_map.h"

namespace sdb::network::pg {

bool IsRoleMember(std::string_view member, std::string_view group) {
  duckdb::idx_t member_oid = 0;
  duckdb::idx_t group_oid = 0;
  if (!catalog::ReadEntry<duckdb::RoleEntry>(
        member,
        [&](const duckdb::RoleEntry& role) { member_oid = role.oid; }) ||
      !catalog::ReadEntry<duckdb::RoleEntry>(
        group, [&](const duckdb::RoleEntry& role) { group_oid = role.oid; })) {
    return false;
  }
  const auto roles = catalog::RolesOf(nullptr);
  const auto access = roles->Access(member_oid);
  return access && access->BelongsTo(group_oid);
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
#if defined(__APPLE__)
  std::array<char, 4096> buffer{};
  passwd entry{};
  passwd* found = nullptr;
  if (getpwuid_r(uid, &entry, buffer.data(), buffer.size(), &found) == 0 &&
      found) {
    return found->pw_name;
  }
#else
  const auto passwd = irs::ReadWhole<std::string>(
    duckdb::QueryContext{},
    irs::DuckDBEngine::Instance().instance().GetInternalFileSystem(),
    "/etc/passwd");
  for (std::string_view line : absl::StrSplit(passwd, '\n')) {
    const auto field = [&] {
      const auto end = line.find(':');
      const auto value = line.substr(0, end);
      line.remove_prefix(end == std::string_view::npos ? line.size() : end + 1);
      return value;
    };
    const auto name = field();
    field();
    const auto id = field();
    uint32_t parsed = 0;
    const auto* end = id.data() + id.size();
    const auto [last, ec] = fast_float::from_chars(id.data(), end, parsed);
    if (ec == std::errc{} && last == end && parsed == uid) {
      return std::string{name};
    }
  }
#endif
  SDB_INFO(GENERAL, "local user with ID ", uid, " does not exist");
  return {};
}

std::vector<std::string> ReloadAuthConfig() {
  auto& config =
    duckdb::DBConfig::GetConfig(irs::DuckDBEngine::Instance().instance());
  std::vector<std::string> errors;
  std::string text;
  if (auto error = hba::LoadHbaFile(text); error.empty()) {
    config.SetOptionByName("hba", duckdb::Value{text});
  } else {
    errors.push_back(std::move(error));
  }
  if (auto error = hba::LoadIdentFile(text); error.empty()) {
    config.SetOptionByName("sdb_ident", duckdb::Value{std::move(text)});
  } else {
    errors.push_back(std::move(error));
  }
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
    catalog::ReadEntry<duckdb::RoleEntry>(
      user, [&](const duckdb::RoleEntry& role) {
        if (!role.Password().empty()) {
          decision.method = IsMd5Verifier(role.Password()) ? hba::Method::Md5
                                                           : hba::Method::Scram;
        }
      });
  }
  return decision;
}

RoleLogin ReadRoleLogin(std::string_view user) {
  RoleLogin login;
  catalog::ReadEntry<duckdb::RoleEntry>(
    user, [&](const duckdb::RoleEntry& role) {
      login.oid = role.oid;
      login.can_login = role.CanLogin();
      login.password_expired =
        role.HasValidUntil() &&
        duckdb::Timestamp::GetCurrentTimestamp().value >= role.ValidUntil();
    });
  return login;
}

}  // namespace sdb::network::pg
