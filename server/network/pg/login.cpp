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

#include <absl/algorithm/container.h>
#include <sys/socket.h>

#include <array>
#include <duckdb/catalog/catalog_entry/role_entry.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <span>

#include "catalog/cluster.h"
#include "network/credentials.h"

namespace sdb::network::pg {
namespace {

void SetAddress(const asio_ns::ip::address& address, int& family,
                std::array<uint8_t, 16>& bytes) {
  if (address.is_v4()) {
    family = AF_INET;
    absl::c_copy(address.to_v4().to_bytes(), bytes.begin());
  } else {
    family = AF_INET6;
    absl::c_copy(address.to_v6().to_bytes(), bytes.begin());
  }
}

}  // namespace

hba::Decision DecideLogin(const LoginPeer& peer, std::string_view user,
                          std::string_view database) {
  const hba::MembershipFn is_member = [](std::string_view member,
                                         std::string_view group) {
    duckdb::idx_t member_oid = 0;
    duckdb::idx_t group_oid = 0;
    if (!catalog::ReadEntry<duckdb::RoleEntry>(
          member,
          [&](const duckdb::RoleEntry& role) { member_oid = role.oid; }) ||
        !catalog::ReadEntry<duckdb::RoleEntry>(
          group,
          [&](const duckdb::RoleEntry& role) { group_oid = role.oid; })) {
      return false;
    }
    const auto roles = catalog::RolesOf(nullptr);
    const auto access = roles->Access(member_oid);
    return access && access->BelongsTo(group_oid);
  };

  hba::ClientInfo client;
  client.is_local = peer.is_local;
  client.is_ssl = peer.is_ssl;
  if (!peer.address.is_unspecified()) {
    SetAddress(peer.address, client.family, client.addr);
  }
  client.user = user;
  client.database = database;
  const auto ruleset = hba::GetHbaRuleset();
  const std::span<const hba::Rule> rules = ruleset->rules;
  auto decision = hba::Decide(rules, client, is_member);
  if (decision.kind == hba::Decision::Kind::Trust && decision.rule &&
      decision.rule->line_number == 0 &&
      hba::Decide(rules.subspan(decision.rule->seq + 1), client, is_member)
          .kind != hba::Decision::Kind::Trust) {
    catalog::ReadEntry<duckdb::RoleEntry>(
      user, [&](const duckdb::RoleEntry& role) {
        if (!role.Password().empty()) {
          decision.kind = hba::Decision::Kind::Method;
          decision.method = IsMd5Verifier(role.Password()) ? hba::Method::Md5
                                                           : hba::Method::Scram;
        }
      });
  }
  return decision;
}

bool AddressIn(const asio_ns::ip::address& address,
               std::span<const hba::AddrMatcher> blocks) {
  int family = 0;
  std::array<uint8_t, 16> bytes{};
  SetAddress(address, family, bytes);
  return absl::c_any_of(blocks, [&](const hba::AddrMatcher& block) {
    return block.Matches(family, bytes);
  });
}

RoleLogin ReadRoleLogin(std::string_view user) {
  RoleLogin login;
  catalog::ReadEntry<duckdb::RoleEntry>(
    user, [&](const duckdb::RoleEntry& role) {
      login.can_login = role.CanLogin();
      login.password_expired =
        role.HasValidUntil() &&
        duckdb::Timestamp::GetCurrentTimestamp().value >= role.ValidUntil();
    });
  return login;
}

}  // namespace sdb::network::pg
